"""Configuração por variáveis de ambiente e criação dos tópicos."""

import os

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

# A conexão com o banco usa as variáveis padrão: PGHOST, PGUSER, PGPASSWORD, PGDATABASE.
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "transactions")
DLQ_TOPIC = f"{TOPIC}.dlq"
GROUP_ID = os.environ.get("KAFKA_GROUP", "fraud-detector")


def ensure_topics() -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    topics = [
        NewTopic(TOPIC, num_partitions=3, replication_factor=1),
        NewTopic(DLQ_TOPIC, num_partitions=1, replication_factor=1),
    ]
    for future in admin.create_topics(topics, request_timeout=15).values():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
