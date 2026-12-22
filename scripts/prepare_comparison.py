import json
from hashlib import sha256
from pathlib import Path

import polars as pl

from streaming.catalog import open_catalog
from streaming.prepare_batch import BATCH_SIZE, SOURCE_FIELDS, select_vacancies, serialize_batch, write_batch

DATA = Path("data")
COMPARISON_SIZE = 300


def verify_original(batch: list[dict], manifest: dict, answers: pl.DataFrame) -> None:
    original = batch[:BATCH_SIZE]
    ids = [row["vacancy_id"] for row in original]
    if manifest["count"] != BATCH_SIZE or ids != manifest["vacancy_ids"]:
        raise ValueError("Первые 150 ID или их порядок отличаются от выборки ДЗ 7")
    if sha256(serialize_batch(original)).hexdigest() != manifest["batch_sha256"]:
        raise ValueError("Содержимое первых 150 вакансий отличается от выборки ДЗ 7")
    if answers.height != BATCH_SIZE or set(answers["vacancy_id"]) != set(ids):
        raise ValueError("ID в results/answers.csv не соответствуют выборке ДЗ 7")


def main() -> None:
    manifest = json.loads((DATA / "vacancy_ids.json").read_text(encoding="utf-8"))
    snapshot_id = manifest["snapshot_id"]
    table_name = manifest["table"]
    with open_catalog() as catalog:
        table = catalog.load_table(table_name)
        if table.snapshot_by_id(snapshot_id) is None:
            raise ValueError(f"В {table_name} нет снимка ДЗ 7 {snapshot_id}")
        scan = table.scan(snapshot_id=snapshot_id, selected_fields=SOURCE_FIELDS)
        rows = scan.to_arrow().to_pylist()

    batch = select_vacancies(rows, size=COMPARISON_SIZE)
    verify_original(batch, manifest, pl.read_csv("results/answers.csv"))
    write_batch(DATA, batch, table_name, snapshot_id, suffix=f"_{COMPARISON_SIZE}")
    print(f"{table_name}, снимок {snapshot_id}: отобрано {len(batch)} из {len(rows)} вакансий")
    print("Первые 150 вакансий совпадают с ДЗ 7 по ID, порядку и SHA-256. Ответы сверены по ID.")


if __name__ == "__main__":
    main()
