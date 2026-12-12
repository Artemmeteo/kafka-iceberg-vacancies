import argparse
import json
import os
from datetime import datetime, timezone
from functools import cache
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from jsonschema import Draft202012Validator, FormatChecker


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def log(event, **fields):
    print(json.dumps({"time": now(), "event": event, **fields}, ensure_ascii=False), flush=True)


@cache
def validator(contract):
    path = Path(__file__).resolve().parents[1] / "schemas" / f"{contract}.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=FormatChecker())


def read_completed_topic(topic, group, count, contract):
    """Проверить offsets группы и прочитать партицию без подтверждения сообщений."""
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": group,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    try:
        partition = TopicPartition(topic, 0)
        low, high = consumer.get_watermark_offsets(partition, timeout=10)
        committed = consumer.committed([partition], timeout=10)[0]
        if (low, high, committed.offset) != (0, count, count):
            raise RuntimeError(f"{topic}: low={low}, high={high}, committed={committed.offset}")
        consumer.assign([TopicPartition(topic, 0, 0)])
        records = []
        for offset in range(count):
            message = consumer.poll(10)
            if message is None or message.error() or message.offset() != offset:
                raise RuntimeError(f"Ошибка чтения {topic}, partition=0, offset={offset}")
            record = json.loads(message.value())
            validator(contract).validate(record)
            if message.key() != str(record["vacancy_id"]).encode():
                raise ValueError(f"{topic}: ключ сообщения расходится с vacancy_id")
            records.append(record)
        return records, committed.offset
    finally:
        consumer.close()


def parse_limit(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--limit", type=int, help="Остановиться после N сообщений")
    limit = parser.parse_args().limit
    if limit is not None and limit < 1:
        parser.error("--limit должен быть положительным")
    return limit


def new_producer():
    return Producer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 30000,
    })


def publish(producer, topic, contract, record):
    validator(contract).validate(record)
    reports = []

    def delivered(error, message):
        reports.append((error, message))

    producer.produce(
        topic, key=str(record["vacancy_id"]),
        value=json.dumps(record, ensure_ascii=False).encode("utf-8"),
        on_delivery=delivered,
    )
    if producer.flush(35) or not reports:
        raise TimeoutError(f"Нет подтверждения Kafka для {topic}")
    error, message = reports[0]
    if error is not None:
        raise KafkaException(error)
    log("published", topic=topic, partition=message.partition(), offset=message.offset(),
        vacancy_id=record["vacancy_id"])


def consume(topic, group, contract, handle, limit):
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "max.poll.interval.ms": 600000,
        "allow.auto.create.topics": False,
    })
    count = 0
    try:
        consumer.subscribe([topic])
        while limit is None or count < limit:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            record = json.loads(message.value())
            validator(contract).validate(record)
            log("received", group=group, topic=topic, partition=message.partition(),
                offset=message.offset(), vacancy_id=record["vacancy_id"])
            handle(record)
            positions = consumer.commit(message=message, asynchronous=False)
            for position in positions:
                if position.error:
                    raise KafkaException(position.error)
            count += 1
            log("committed", group=group, topic=topic, partition=message.partition(),
                offset=message.offset(), next_offset=message.offset() + 1,
                vacancy_id=record["vacancy_id"])
    except KeyboardInterrupt:
        log("consumer_stopped", group=group, topic=topic)
    finally:
        consumer.close()
