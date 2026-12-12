"""Проверка трёх сервисов на отдельном наборе топиков, групп и таблице."""
import json
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

from streaming.catalog import open_catalog
from streaming.messaging import read_completed_topic


def main():
    count = 3
    run_id = "smoke_" + uuid4().hex[:12]
    output = Path("logs") / run_id
    output.mkdir(parents=True)
    env = os.environ | {
        "KAFKA_VACANCIES_TOPIC": run_id + ".vacancies",
        "KAFKA_ANSWERS_TOPIC": run_id + ".answers",
        "KAFKA_DECISION_GROUP": run_id + ".decision",
        "KAFKA_SINK_GROUP": run_id + ".sink",
        "ICEBERG_ANSWERS_TABLE": f"streaming_test.{run_id}",
    }
    print(f"Тестовый прогон: {output}", flush=True)

    def run(service, *args, label=None, overrides=None):
        with (output / f"{label or service}.log").open("w", encoding="utf-8") as logfile:
            subprocess.run(
                [sys.executable, "-m", f"streaming.{service}", *args],
                env=env | (overrides or {}), stdout=logfile, stderr=subprocess.STDOUT,
                timeout=180, check=True,
            )

    run("setup")
    for service in ("producer", "decision", "sink"):
        run(service, "--limit", str(count))

    vacancies, decision_offset = read_completed_topic(
        env["KAFKA_VACANCIES_TOPIC"], env["KAFKA_DECISION_GROUP"], count, "vacancies"
    )
    answers, sink_offset = read_completed_topic(
        env["KAFKA_ANSWERS_TOPIC"], env["KAFKA_SINK_GROUP"], count, "answers"
    )
    source = [json.loads(line) for line in Path("data/vacancies.jsonl").read_bytes().splitlines()[:count]]
    for sent, original in zip(vacancies, source, strict=True):
        if any(sent[field] != original[field] for field in ("vacancy_id", "name", "description")):
            raise ValueError("Сообщение vacancies расходится с входным батчем")
    ids = [row["vacancy_id"] for row in source]
    if ids != [row["vacancy_id"] for row in answers] or len(set(ids)) != count:
        raise ValueError("Состав или порядок ID в answers расходится с батчем")
    if any(row["model"] != env["OLLAMA_MODEL"] for row in answers):
        raise ValueError("В answers указана другая модель")

    table_name = env["ICEBERG_ANSWERS_TABLE"]
    with open_catalog() as catalog:
        table = catalog.load_table(table_name)
        expected = sorted(answers, key=lambda row: row["vacancy_id"])

        def verify_table():
            table.refresh()
            rows = table.scan().to_arrow().to_pylist()
            if sorted(rows, key=lambda row: row["vacancy_id"]) != expected:
                raise ValueError(f"{table_name}: содержимое расходится с топиком answers")
            return len(rows)

        row_count = verify_table()
        run("sink", "--limit", str(count), label="sink_replay",
            overrides={"KAFKA_SINK_GROUP": run_id + ".sink_replay"})
        replay_count = verify_table()

    summary = {
        "vacancies_topic": env["KAFKA_VACANCIES_TOPIC"], "answers_topic": env["KAFKA_ANSWERS_TOPIC"],
        "decision_group": env["KAFKA_DECISION_GROUP"], "sink_group": env["KAFKA_SINK_GROUP"],
        "decision_committed_offset": decision_offset, "sink_committed_offset": sink_offset,
        "table": table_name, "rows": row_count, "rows_after_replay": replay_count, "answers": answers,
    }
    (output / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
    print(f"Проверено {count} вакансии, после повтора {replay_count} строки в {table_name}")


if __name__ == "__main__":
    main()
