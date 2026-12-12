"""Сверка завершённого прогона и экспорт проверенного снапшота Iceberg."""
import argparse
import csv
import json
import os
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from streaming.catalog import open_catalog
from streaming.messaging import read_completed_topic, validator
from streaming.prepare_batch import BATCH_SIZE
from streaming.sink import ANSWER_SCHEMA

COLUMNS = tuple(field.name for field in ANSWER_SCHEMA.fields)
OUTPUT = Path("results/answers.csv")


def read_run_inputs(run_dir):
    run = json.loads((run_dir / "summary.json").read_bytes())
    manifest = json.loads(Path("data/vacancy_ids.json").read_bytes())
    expected = manifest["vacancy_ids"]
    if len(expected) != BATCH_SIZE or len(set(expected)) != BATCH_SIZE:
        raise ValueError(f"Манифест должен содержать {BATCH_SIZE} уникальных ID")
    if (
        run["published"] != BATCH_SIZE
        or run["completed"] != BATCH_SIZE
        or run["batch_sha256"] != manifest["batch_sha256"]
        or run["source_snapshot_id"] != manifest["snapshot_id"]
    ):
        raise ValueError("Сводка зачётного прогона расходится с манифестом батча")

    vacancies, _ = read_completed_topic(
        os.environ["KAFKA_VACANCIES_TOPIC"], run["decision_group"], BATCH_SIZE, "vacancies"
    )
    if [row["vacancy_id"] for row in vacancies] != expected:
        raise ValueError("Состав или порядок ID в vacancies расходится с манифестом")
    answers, _ = read_completed_topic(
        os.environ["KAFKA_ANSWERS_TOPIC"], run["sink_group"], run["answers_messages"], "answers"
    )
    first_answer_by_id = {}
    for answer in answers:
        if answer["model"] != run["model"]:
            raise ValueError(f"Ответ для {answer['vacancy_id']} получен от другой модели")
        first_answer_by_id.setdefault(answer["vacancy_id"], answer)
    if first_answer_by_id.keys() != set(expected):
        raise ValueError("Множество ID в answers расходится с отправленными вакансиями")

    return run["table"], expected, first_answer_by_id


def verify_iceberg(table_name, snapshot_id, expected, first_answer_by_id):
    with open_catalog() as catalog:
        table = catalog.load_table(table_name)
        if table.schema() != ANSWER_SCHEMA:
            raise ValueError(f"Схема {table_name} расходится с ожидаемой схемой answers")
        snapshot = table.current_snapshot() if snapshot_id is None else table.snapshot_by_id(snapshot_id)
        if snapshot is None:
            raise ValueError(f"Не найден запрошенный снапшот для {table_name}")
        scan = table.scan(snapshot_id=snapshot.snapshot_id)
        rows = scan.to_arrow().to_pylist()

    seen = Counter()
    for row in rows:
        validator("answers").validate(row)
        seen[row["vacancy_id"]] += 1
    missing = sorted(set(expected) - seen.keys())
    extra = sorted(seen.keys() - set(expected))
    duplicates = sorted(vacancy_id for vacancy_id, count in seen.items() if count > 1)
    if len(rows) != BATCH_SIZE or missing or extra or duplicates:
        raise ValueError(
            f"{table_name}: строк {len(rows)}, пропущенные ID {missing}, "
            f"лишние ID {extra}, повторные ID {duplicates}"
        )
    for row in rows:
        vacancy_id = row["vacancy_id"]
        if row != first_answer_by_id[vacancy_id]:
            raise ValueError(f"Поля ответа Kafka и Iceberg расходятся для {vacancy_id}")
    order = {vacancy_id: index for index, vacancy_id in enumerate(expected)}
    rows.sort(key=lambda row: order[row["vacancy_id"]])
    return snapshot.snapshot_id, rows


def verify_csv(path, rows):
    with path.open(encoding="utf-8", newline="") as stream:
        parsed = list(csv.reader(stream))
    expected = [list(COLUMNS)] + [[str(row[field]) for field in COLUMNS] for row in rows]
    if parsed != expected:
        raise ValueError(f"Заголовок или значения {path} расходятся с проверенным снапшотом Iceberg")


def export_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as temp_dir:
        staged = Path(temp_dir) / path.name
        with staged.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=COLUMNS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        verify_csv(staged, rows)
        staged.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path, help="Папка с итоговой сводкой зачётного прогона")
    parser.add_argument("--snapshot-id", type=int, help="ID снапшота ответов, по умолчанию текущий")
    parser.add_argument("--check-only", action="store_true", help="Сверить сохранённый CSV без перезаписи")
    args = parser.parse_args()

    table_name, expected, first_answer_by_id = read_run_inputs(args.run_dir)
    snapshot_id, rows = verify_iceberg(table_name, args.snapshot_id, expected, first_answer_by_id)
    if args.check_only:
        verify_csv(OUTPUT, rows)
    else:
        export_csv(OUTPUT, rows)

    print(f"{table_name}, снапшот {snapshot_id}: {len(rows)} строк, 0 пропусков, 0 лишних ID, 0 дублей")
    print("Оба топика и ответы Iceberg прошли проверку схем. Все поля Kafka и Iceberg совпадают.")
    print(f"{OUTPUT}: {len(rows)} строк, заголовок и значения проверены")


if __name__ == "__main__":
    main()
