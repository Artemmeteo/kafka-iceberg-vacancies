import argparse
import json
import shutil
import socket
import subprocess
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from statistics import median
from time import perf_counter, sleep

import httpx
import polars as pl

from streaming.decision import QUESTIONS, classify
from streaming.messaging import validator

MODELS = {"08b": "kev-gguf:0.8b-q8_0", "4b": "kev-gguf:4b-q4_K_M"}
RESULTS = Path("results")


def model_file(model):
    output = subprocess.check_output(["ollama", "show", model, "--modelfile"], text=True)
    weights = Path(next(line[5:] for line in output.splitlines() if line.startswith("FROM ")))
    if not weights.is_file() or not weights.name.startswith("sha256-"):
        raise ValueError(f"Не найден локальный файл весов {model}")
    return weights


@contextmanager
def decision_server(weights, key):
    root = Path(shutil.which("ollama")).resolve().parents[1]
    runner = root / "libexec/lib/ollama/llama-server"
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    command = [
        str(runner), "--model", str(weights), "--host", "127.0.0.1", "--port", str(port),
        "--offline", "--no-webui", "--kv-unified", "--cache-ram", "0",
        "-c", "4096", "-np", "2", "-b", "512", "-ub", "128",
    ]
    log = Path(".cache") / f"server_{key}.log"
    with log.open("a") as out, httpx.Client(
        base_url=f"http://127.0.0.1:{port}", timeout=240, trust_env=False
    ) as client:
        process = subprocess.Popen(command, stdout=out, stderr=subprocess.STDOUT)
        try:
            deadline = perf_counter() + 180
            while process.poll() is None and perf_counter() < deadline:
                try:
                    if client.get("/health", timeout=2).is_success:
                        break
                except httpx.TransportError:
                    pass
                sleep(0.5)
            else:
                raise RuntimeError(f"Не удалось запустить модель, см. {log}")
            loaded = client.get("/v1/models").raise_for_status().json()["models"][0]["name"]
            if Path(loaded).name != weights.name:
                raise ValueError("Сервер загрузил другие веса")
            yield client
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def load_inputs():
    manifest = json.loads(Path("data/vacancy_ids_300.json").read_text())
    payload = Path("data/vacancies_300.jsonl").read_bytes()
    if sha256(payload).hexdigest() != manifest["batch_sha256"]:
        raise ValueError("Неверная контрольная сумма выборки")
    rows = pl.read_ndjson(payload).to_dicts()
    ids = [row["vacancy_id"] for row in rows]
    if ids != manifest["vacancy_ids"] or len(ids) != 300 or len(set(ids)) != 300:
        raise ValueError("Нарушена целостность выборки")
    original = pl.read_csv(RESULTS / "answers.csv").to_dicts()
    if sorted(row["vacancy_id"] for row in original) != sorted(ids[:150]):
        raise ValueError("Ответы ДЗ 7 не соответствуют первым 150 вакансиям")
    for row in original:
        check_answer(row, MODELS["08b"])
    return rows, original, manifest["batch_sha256"]


def check_answer(answer, model):
    validator("answers").validate(answer)
    if answer["model"] != model:
        raise ValueError("Модель в ответе не соответствует прогону")


def save(path, text):
    temp = path.with_suffix(".tmp")
    temp.write_text(text, encoding="utf-8")
    temp.replace(path)


def run(key):
    rows, original, batch_hash = load_inputs()
    model = MODELS[key]
    weights = model_file(model)
    digest = weights.name
    pending = rows[150:] + (rows[:150] if key == "4b" else [])
    config = dict(model=model, weights=digest, batch=batch_hash, questions=QUESTIONS)
    path = Path(".cache") / f"comparison_{key}.json"
    path.parent.mkdir(exist_ok=True)
    state = json.loads(path.read_text()) if path.exists() else dict(config=config, records=[])
    if state["config"] != config:
        raise ValueError("Изменились условия прогона")
    records = state["records"]
    for i, record in enumerate(records):
        check_answer(record["answer"], model)
        if record["answer"]["vacancy_id"] != pending[i]["vacancy_id"]:
            raise ValueError("Нарушен порядок сохранённых ответов")
    if len(records) < len(pending):
        with decision_server(weights, key) as client:
            classify(client, model, {"vacancy_id": 1, "name": "Java Developer", "description": "Работа в офисе"})
            for vacancy in pending[len(records):]:
                start = perf_counter()
                answer = classify(client, model, vacancy)
                elapsed = round(perf_counter() - start, 6)
                check_answer(answer, model)
                records.append(dict(answer=answer, seconds=elapsed))
                save(path, json.dumps(state, ensure_ascii=False))
                print(f"{model} {len(records)}/{len(pending)} {elapsed:.2f} s", flush=True)

    answers = [r["answer"] for r in records]
    answers = original + answers if key == "08b" else answers[150:] + answers[:150]
    if [a["vacancy_id"] for a in answers] != [v["vacancy_id"] for v in rows]:
        raise ValueError("Неверный состав итоговой выгрузки")
    save(RESULTS / f"answers_kev_{key}.csv", pl.DataFrame(answers).write_csv())
    times = [r["seconds"] for r in records[:150]]
    if key == "08b":
        timings = pl.DataFrame({"vacancy_id": [v["vacancy_id"] for v in pending], "seconds": times})
        save(RESULTS / "inference_times_08b.csv", timings.write_csv())
    metrics_path = RESULTS / "inference_metrics.json"
    metrics = json.loads(metrics_path.read_text()) if metrics_path.exists() else {}
    metrics[key] = dict(
        model=model, weights=digest, batch_sha256=batch_hash,
        reused=300 - len(records), measured=len(records),
        total_seconds=round(sum(r["seconds"] for r in records), 3),
        comparison=dict(first_row=151, last_row=300, count=len(times),
                        seconds=round(sum(times), 3), median_seconds=round(median(times), 3),
                        vacancies_per_minute=round(60 * len(times) / sum(times), 2)),
    )
    save(metrics_path, json.dumps(metrics, ensure_ascii=False, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("key", choices=[*MODELS, "both"], nargs="?", default="both")
    args = parser.parse_args()
    for key in MODELS if args.key == "both" else [args.key]:
        run(key)


if __name__ == "__main__":
    main()
