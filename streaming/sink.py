import os

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, NestedField, StringType

from .catalog import open_catalog
from .messaging import consume, log, parse_limit


ANSWER_SCHEMA = Schema(
    NestedField(1, "vacancy_id", IntegerType(), required=True),
    NestedField(2, "grade", StringType(), required=True),
    NestedField(3, "work_format", StringType(), required=True),
    NestedField(4, "model", StringType(), required=True),
    NestedField(5, "answered_at", StringType(), required=True),
    identifier_field_ids=[1],
)


def answers_table(catalog):
    identifier = os.environ["ICEBERG_ANSWERS_TABLE"]
    namespace, _ = identifier.rsplit(".", 1)
    catalog.create_namespace_if_not_exists(namespace)
    table = catalog.create_table_if_not_exists(identifier, schema=ANSWER_SCHEMA)
    if table.schema() != ANSWER_SCHEMA:
        raise ValueError(f"Схема {identifier} расходится с ожидаемой схемой answers")
    return table


def main():
    limit = parse_limit("Сохранить ответы модели в Iceberg")
    with open_catalog() as catalog:
        table = answers_table(catalog)

        def handle(record):
            batch = pa.Table.from_pylist([record], schema=table.schema().as_arrow())
            result = table.upsert(batch, join_cols=["vacancy_id"], when_matched_update_all=False)
            log("iceberg_write", table=os.environ["ICEBERG_ANSWERS_TABLE"],
                vacancy_id=record["vacancy_id"], inserted=result.rows_inserted)

        consume(os.environ["KAFKA_ANSWERS_TOPIC"], os.environ["KAFKA_SINK_GROUP"],
                "answers", handle, limit)


if __name__ == "__main__":
    main()
