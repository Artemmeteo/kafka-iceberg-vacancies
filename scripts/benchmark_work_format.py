import argparse
import json
import os
from hashlib import sha256
from pathlib import Path
from time import perf_counter

import httpx

from streaming.decision import QUESTIONS, ask_ollama

SAMPLE_SIZE = 20
CHUNK_SIZE = 1600
OVERLAP = 240
FORMAT_QUESTION = {"work_format": QUESTIONS["work_format"]}
FORMAT_PRIORITY = ("удалённо", "гибрид", "офис", "не указано")


def split_description(description):
    start = 0
    while start + CHUNK_SIZE < len(description):
        limit = start + CHUNK_SIZE
        end = description.rfind(" ", limit - OVERLAP, limit)
        if end == -1:
            end = limit
        yield description[start:end]
        start = end - OVERLAP
    yield description[start:]


def measure(client, model, name, description):
    started = perf_counter()
    try:
        result = ask_ollama(client, model, name, description, FORMAT_QUESTION)
    except httpx.HTTPStatusError as error:
        detail = error.response.text
        if error.response.status_code == 400 and "context" in detail.lower():
            return {"seconds": perf_counter() - started, "context_error": detail, "answer": None}
        raise
    seconds = perf_counter() - started
    answer = result["answers"]["work_format"]["choice"]
    if answer not in FORMAT_PRIORITY:
        raise ValueError(f"Ollama вернула недопустимый формат: {answer!r}")
    return {
        "answer": answer,
        "seconds": seconds,
        "input_tokens": result["usage"]["input_tokens"],
        "cached_tokens": result.get("prompt_eval_cached_count"),
    }


def main():
    parser = argparse.ArgumentParser(description="Сравнить целый текст вакансии и чанки")
    parser.add_argument("--all", action="store_true", help="Проверить весь батч вакансий")
    args = parser.parse_args()

    payload = Path("data/vacancies.jsonl").read_bytes()
    manifest = json.loads(Path("data/vacancy_ids.json").read_bytes())
    if sha256(payload).hexdigest() != manifest["batch_sha256"]:
        raise ValueError("Хеш входного батча расходится с манифестом")
    batch = [json.loads(line) for line in payload.splitlines()]
    if [row["vacancy_id"] for row in batch] != manifest["vacancy_ids"]:
        raise ValueError("Порядок ID в батче расходится с манифестом")
    ranked = sorted(batch, key=lambda row: (-len(row["description"]), row["vacancy_id"]))
    longest = ranked[:SAMPLE_SIZE]
    sample = ranked if args.all else longest
    manual = json.loads(Path("data/work_format_labels.json").read_bytes())
    labels = {row["vacancy_id"]: row["work_format"] for row in manual["labels"]}
    if len(labels) != SAMPLE_SIZE or labels.keys() != {row["vacancy_id"] for row in longest}:
        raise ValueError("Ручная разметка должна покрывать 20 самых длинных описаний")
    if any(label not in FORMAT_PRIORITY for label in labels.values()):
        raise ValueError("Ручная разметка содержит недопустимый формат")

    model = os.environ["OLLAMA_MODEL"]
    measurements = []
    with httpx.Client(base_url=os.environ["OLLAMA_BASE_URL"], timeout=120, trust_env=False) as client:
        warmup = measure(client, model, "Java Developer", "Офисный формат работы.")
        if warmup["answer"] is None:
            raise RuntimeError("Прогрев модели завершился ошибкой")
        running = client.get("/api/ps").raise_for_status().json()["models"]
        context = next(row["context_length"] for row in running if row["name"] == model)
        version = client.get("/api/version").raise_for_status().json()["version"]
        models = client.get("/api/tags").raise_for_status().json()["models"]
        digest = next(row["digest"] for row in models if row["name"] == model)
        negative_control = measure(client, model, "Проверка переполнения", "text " * (context + 400))
        if "context_error" not in negative_control:
            raise RuntimeError("Контрольный запрос сверх контекста не был явно отклонён")

        for index, row in enumerate(sample):
            vacancy_id = row["vacancy_id"]
            name, description = row["name"], row["description"]
            modes = ("full", "chunks") if index % 2 == 0 else ("chunks", "full")
            result = {
                "vacancy_id": vacancy_id,
                "description_chars": len(description),
                "label": labels.get(vacancy_id),
                "order": list(modes),
            }
            for mode in modes:
                parts = (description,) if mode == "full" else split_description(description)
                calls = [measure(client, model, name, part) for part in parts]
                choices = {call["answer"] for call in calls}
                if mode == "full":
                    answer = calls[0]["answer"]
                else:
                    if None in choices:
                        raise RuntimeError(f"Фрагмент вакансии {vacancy_id} вышел за пределы контекста")
                    answer = next(choice for choice in FORMAT_PRIORITY if choice in choices)
                result[mode] = {
                    "answer": answer,
                    "seconds": sum(call["seconds"] for call in calls),
                    "calls": calls,
                }
            measurements.append(result)
            print(f"{index + 1:02}/{len(sample)} {vacancy_id}", flush=True)

    totals = {}
    for mode in ("full", "chunks"):
        totals[mode] = {
            "correct": sum(
                row["label"] is not None and row[mode]["answer"] == row["label"]
                for row in measurements
            ),
            "seconds": sum(row[mode]["seconds"] for row in measurements),
            "requests": sum(len(row[mode]["calls"]) for row in measurements),
        }
    context_rejections = [row["vacancy_id"] for row in measurements if row["full"]["answer"] is None]
    changed = [
        row["vacancy_id"] for row in measurements
        if row["full"]["answer"] is not None and row["full"]["answer"] != row["chunks"]["answer"]
    ]
    report = {
        "source_snapshot_id": manifest["snapshot_id"],
        "batch_sha256": manifest["batch_sha256"],
        "model": model,
        "model_digest": digest,
        "ollama_version": version,
        "context_tokens": context,
        "chunk_size_chars": CHUNK_SIZE,
        "overlap_chars": OVERLAP,
        "question": FORMAT_QUESTION,
        "aggregation_priority": FORMAT_PRIORITY,
        "warmup": warmup,
        "oversized_control": negative_control,
        "sample_size": len(sample),
        "labeled_count": len(labels),
        "totals": totals,
        "chunks_to_full_time_ratio": totals["chunks"]["seconds"] / totals["full"]["seconds"],
        "changed_ids": changed,
        "full_context_rejections": context_rejections,
        "measurements": measurements,
    }
    filename = "work_format_benchmark_full.json" if args.all else "work_format_benchmark.json"
    output = Path("logs") / filename
    output.parent.mkdir(exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(output)


if __name__ == "__main__":
    main()
