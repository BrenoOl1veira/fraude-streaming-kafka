"""Fluxo completo com Kafka e PostgreSQL reais, em tópico, grupo e banco próprios.

Executar com: pytest -m integration
"""

from datetime import UTC, datetime
from uuid import uuid4

import psycopg
import pytest
from confluent_kafka import Consumer, Producer

from fraud_stream import config, consumer
from fraud_stream.producer import generate

pytestmark = pytest.mark.integration

TEST_DB = "fraude_teste"


@pytest.fixture
def topic(monkeypatch):
    name = f"teste-{uuid4().hex[:8]}"
    for module in (config, consumer):
        monkeypatch.setattr(module, "TOPIC", name)
        monkeypatch.setattr(module, "DLQ_TOPIC", f"{name}.dlq")
    monkeypatch.setattr(consumer, "GROUP_ID", name)
    with psycopg.connect(autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        admin.execute(f"CREATE DATABASE {TEST_DB}")
        monkeypatch.setenv("PGDATABASE", TEST_DB)
        yield name
        admin.execute(f"DROP DATABASE {TEST_DB} WITH (FORCE)")


def publish(topic, events):
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP})
    for key, value in events:
        producer.produce(topic, value, key)
    assert producer.flush(30) == 0


def counts():
    with psycopg.connect() as conn:
        return conn.execute(
            "SELECT (SELECT count(*) FROM transactions), (SELECT count(*) FROM fraud_alerts)"
        ).fetchone()


def read_dlq(topic, expected):
    reader = Consumer(
        {
            "bootstrap.servers": config.BOOTSTRAP,
            "group.id": f"{topic}-leitor",
            "auto.offset.reset": "earliest",
        }
    )
    reader.subscribe([f"{topic}.dlq"])
    messages = reader.consume(expected, timeout=20)
    reader.close()
    return messages


def test_end_to_end_then_replay(topic, monkeypatch):
    config.ensure_topics()
    events = list(generate(1000, datetime(2025, 1, 1, tzinfo=UTC), seed=7))
    publish(topic, events)

    stats = consumer.run(idle_exit=3)
    # 1000 regulares, mais 6 da rajada e 1 valor atípico em cada um dos 2 ciclos.
    assert stats["novos"] == 1014
    assert stats["duplicados"] == 2
    assert stats["rejeitados"] == 2
    assert stats["alertas"] > 0
    first = counts()
    assert first == (1014, stats["alertas"])

    dlq = read_dlq(topic, 2)
    assert [dict(m.headers())["error"] for m in dlq] == [b"campo ausente: event_id"] * 2

    # Um grupo novo relê o tópico inteiro, como após perder os offsets.
    monkeypatch.setattr(consumer, "GROUP_ID", f"{topic}-replay")
    replay = consumer.run(idle_exit=3)
    assert replay["novos"] == 0
    assert replay["duplicados"] == 1016
    assert counts() == first


def test_failure_before_commit_loses_nothing(topic, monkeypatch):
    config.ensure_topics()
    publish(topic, generate(50, datetime(2025, 1, 1, tzinfo=UTC), seed=3))

    original = consumer.process
    calls = 0

    def failing(conn, tx):
        nonlocal calls
        calls += 1
        if calls == 20:
            raise RuntimeError("queda simulada")
        return original(conn, tx)

    monkeypatch.setattr(consumer, "process", failing)
    with pytest.raises(RuntimeError, match="queda simulada"):
        consumer.run(idle_exit=10, batch_size=50)

    monkeypatch.setattr(consumer, "process", original)
    consumer.run(idle_exit=3)
    assert counts()[0] == 50
