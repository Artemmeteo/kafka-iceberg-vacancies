import json
import random
from hashlib import sha256
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import polars as pl
from redis import Redis

from scripts.run_comparison import MODELS, RESULTS, decision_server, load_inputs, model_file, save
from streaming.decision import QUESTIONS, classify

MODEL = MODELS["08b"]
SEED = 42
RATES = (0, 30, 60, 90)


def digest(value):
    payload = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return sha256(payload.encode()).hexdigest()


def make_stream(pool, rate):
    count = len(pool) * (100 - rate) // 100
    chosen = random.Random(SEED).sample(pool, len(pool))[:count]
    rng = random.Random(SEED + rate)
    stream = [(v["vacancy_id"], v) for v in chosen]
    for i in range(len(pool) - count):
        stream.append((2_000_000_000 + i, rng.choice(chosen)))
    rng.shuffle(stream)
    return stream


def benchmark(cache, client, stream, rate, version):
    prefix = f"hw8:{uuid4().hex}:{version}:"
    events = []
    start = perf_counter()
    for vacancy_id, source in stream:
        vacancy = {**source, "vacancy_id": vacancy_id}
        key = prefix + digest([vacancy["name"], vacancy["description"]])
        raw = cache.get(key)
        model_time = 0.0
        if raw is None:
            before = perf_counter()
            answer = classify(client, MODEL, vacancy)
            model_time = perf_counter() - before
            labels = {field: answer[field] for field in ("grade", "work_format")}
            cache.set(key, json.dumps(labels, ensure_ascii=False), ex=3600)
        else:
            labels = json.loads(raw)
        events.append({
            "duplicate_pct": rate,
            "vacancy_id": vacancy_id,
            "source_id": source["vacancy_id"],
            "hit": raw is not None,
            "model_seconds": round(model_time, 6),
            **labels,
        })
    elapsed = perf_counter() - start
    seen = {}
    for event in events:
        original = event["source_id"]
        labels = (event["grade"], event["work_format"])
        if event["hit"] != (original in seen) or seen.setdefault(original, labels) != labels:
            raise ValueError(f"Ошибка повторного использования ответа для {original}")
    if len(seen) != len(events) * (100 - rate) // 100:
        raise ValueError("Неверное число уникальных входов")
    cache.delete(*(prefix + digest([v["name"], v["description"]]) for _, v in stream))
    return events, round(elapsed, 6)


def main():
    rows, _, batch = load_inputs()
    pool = rows[150:]
    if len({(v["name"], v["description"]) for v in pool}) != 150:
        raise ValueError("Нужны 150 уникальных входов")
    weights = model_file(MODEL)
    version = digest([MODEL, weights.name, QUESTIONS])
    Path(".cache").mkdir(exist_ok=True)
    records = []
    metadata = dict(model=MODEL, weights=weights.name, version=version, seed=SEED,
                    batch_sha256=batch, seconds={})
    with Redis(host="127.0.0.1", port=16379, decode_responses=True, socket_timeout=5) as cache:
        metadata["redis"] = cache.info("server")["redis_version"]
        with decision_server(weights, "redis") as client:
            for rate in RATES:
                stream = make_stream(pool, rate)
                print(f"Доля дублей — {rate}%", flush=True)
                events, elapsed = benchmark(cache, client, stream, rate, version)
                records.extend(events)
                metadata["seconds"][rate] = elapsed
                save(Path(".cache/redis_progress.csv"), pl.DataFrame(records).write_csv())
                print(f"{elapsed:.2f} с, попаданий {sum(e['hit'] for e in events)}", flush=True)
    save(RESULTS / "redis_events.csv", pl.DataFrame(records).write_csv())
    save(RESULTS / "redis_benchmark.json", json.dumps(metadata, indent=2) + "\n")


if __name__ == "__main__":
    main()
