import argparse
import json
import os
from datetime import date
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from .catalog import open_catalog

BATCH_SIZE = 150
SOURCE_FIELDS = ("vacancy_id", "name", "description", "published_at")


def select_vacancies(rows: list[dict], size: int = BATCH_SIZE) -> list[dict]:
    vacancies = []
    for row in rows:
        vacancy_id = int(row["vacancy_id"])
        if not isinstance(row["published_at"], date):
            raise ValueError(f"В вакансии {vacancy_id} отсутствует дата публикации")
        if not isinstance(row["name"], str) or not isinstance(row["description"], str):
            raise ValueError(f"В вакансии {vacancy_id} отсутствует название или описание")
        vacancies.append({**row, "vacancy_id": vacancy_id})

    vacancies.sort(key=lambda row: (row["published_at"], row["vacancy_id"]), reverse=True)
    first_by_description = {}
    for vacancy in vacancies:
        first_by_description.setdefault(vacancy["description"], vacancy)

    batch = list(first_by_description.values())[:size]
    if len(batch) != size:
        raise ValueError(
            f"После дедупликации осталось {len(batch)} вакансий из {size} необходимых"
        )
    if len({vacancy["vacancy_id"] for vacancy in batch}) != size:
        raise ValueError("В отобранных вакансиях повторяется vacancy_id")
    return batch


def serialize_batch(batch: list[dict]) -> bytes:
    records = [
        {**vacancy, "published_at": vacancy["published_at"].isoformat()}
        for vacancy in batch
    ]
    jsonl = "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in records)
    return jsonl.encode("utf-8")


def write_batch(
    output_dir: Path, batch: list[dict], table_name: str, snapshot_id: int, suffix: str = ""
) -> None:
    payload = serialize_batch(batch)
    manifest = {
        "table": table_name,
        "snapshot_id": snapshot_id,
        "count": len(batch),
        "batch_sha256": sha256(payload).hexdigest(),
        "vacancy_ids": [record["vacancy_id"] for record in batch],
    }

    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_dir) as temporary_dir:
        batch_path = Path(temporary_dir) / f"vacancies{suffix}.jsonl"
        manifest_path = Path(temporary_dir) / f"vacancy_ids{suffix}.json"
        batch_path.write_bytes(payload)
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        batch_path.replace(output_dir / batch_path.name)
        manifest_path.replace(output_dir / manifest_path.name)


def main() -> None:
    parser = argparse.ArgumentParser(description="Подготовить 150 вакансий из снапшота Iceberg Silver")
    parser.add_argument("--snapshot-id", type=int, help="ID снапшота Silver, по умолчанию текущий")
    parser.add_argument("--output-dir", type=Path, default=Path("data"), help="Папка для батча и списка ID")
    args = parser.parse_args()

    table_name = os.environ["ICEBERG_SOURCE_TABLE"]
    with open_catalog() as catalog:
        table = catalog.load_table(table_name)
        snapshot = (
            table.current_snapshot()
            if args.snapshot_id is None
            else table.snapshot_by_id(args.snapshot_id)
        )
        if snapshot is None:
            raise ValueError(f"Не удалось найти запрошенный снапшот в {table_name}")
        scan = table.scan(snapshot_id=snapshot.snapshot_id, selected_fields=SOURCE_FIELDS)
        rows = scan.to_arrow().to_pylist()

    batch = select_vacancies(rows)
    write_batch(args.output_dir, batch, table_name, snapshot.snapshot_id)
    print(f"{table_name}, снапшот {snapshot.snapshot_id}: отобрано {len(batch)} из {len(rows)} вакансий")


if __name__ == "__main__":
    main()
