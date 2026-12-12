import os

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from .catalog import open_catalog
from .messaging import log
from .sink import answers_table


def main():
    admin = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    topics = [os.environ["KAFKA_VACANCIES_TOPIC"], os.environ["KAFKA_ANSWERS_TOPIC"]]
    if topics[0] == topics[1]:
        raise ValueError("У входного и выходного топиков должны быть разные имена")
    futures = admin.create_topics([NewTopic(name, 1, 1) for name in topics], request_timeout=15)
    for name, future in futures.items():
        try:
            future.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
        metadata = admin.list_topics(topic=name, timeout=10).topics[name]
        if metadata.error or len(metadata.partitions) != 1 or len(metadata.partitions[0].replicas) != 1:
            raise RuntimeError(f"Проверьте конфигурацию топика {name}")
        log("topic_ready", topic=name, partitions=1, replicas=1)
    with open_catalog() as catalog:
        table = answers_table(catalog)
        log("table_ready", table=".".join(table.name()))


if __name__ == "__main__":
    main()
