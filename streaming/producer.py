import json
import os
from hashlib import sha256
from pathlib import Path

from .messaging import new_producer, now, parse_limit, publish


def main():
    limit = parse_limit("Отправить подготовленные вакансии в Kafka")
    payload = Path("data/vacancies.jsonl").read_bytes()
    manifest = json.loads(Path("data/vacancy_ids.json").read_bytes())
    if sha256(payload).hexdigest() != manifest["batch_sha256"]:
        raise ValueError("Контрольная сумма батча расходится с манифестом")
    records = [json.loads(line) for line in payload.splitlines()]
    if [row["vacancy_id"] for row in records] != manifest["vacancy_ids"]:
        raise ValueError("Порядок ID в батче расходится с манифестом")

    producer = new_producer()
    topic = os.environ["KAFKA_VACANCIES_TOPIC"]
    for row in records[:limit]:
        record = {key: row[key] for key in ("vacancy_id", "name", "description")}
        publish(producer, topic, "vacancies", {**record, "sent_at": now()})


if __name__ == "__main__":
    main()
