"""Consome transações, detecta fraude e grava o resultado.

Ordem de confirmação de cada lote: rejeitados entregues, banco, offsets do Kafka.
Se o processo cair no meio, o lote é relido e a chave primária descarta o que já
havia sido gravado. Assim nenhum evento é perdido nem contado duas vezes no banco.
"""

import argparse
import logging
import signal
import time
from collections import Counter

import psycopg
from confluent_kafka import Consumer, KafkaException, Producer

from fraud_stream.config import BOOTSTRAP, DLQ_TOPIC, GROUP_ID, TOPIC, ensure_topics
from fraud_stream.events import InvalidEvent, parse
from fraud_stream.store import ensure_schema, process

log = logging.getLogger("fraud_stream")


def _send_to_dlq(producer: Producer, rejected: list) -> None:
    failures = []
    for msg, reason in rejected:
        producer.produce(
            DLQ_TOPIC,
            msg.value(),
            msg.key(),
            headers={
                "error": reason.encode(),
                "source": f"{msg.topic()}/{msg.partition()}/{msg.offset()}".encode(),
            },
            on_delivery=lambda err, _: err and failures.append(err),
        )
    if producer.flush(30) or failures:
        raise RuntimeError("Não foi possível entregar todos os rejeitados à DLQ")


def handle_batch(messages: list, conn: psycopg.Connection, dlq: Producer) -> Counter:
    stats: Counter = Counter()
    rejected = []
    with conn.transaction():
        for msg in messages:
            if msg.error():
                raise KafkaException(msg.error())
            try:
                tx = parse(msg.value())
            except InvalidEvent as exc:
                rejected.append((msg, str(exc)))
                continue
            rules = process(conn, tx)
            if rules is None:
                stats["duplicados"] += 1
            else:
                stats["novos"] += 1
                stats["alertas"] += len(rules)
        if rejected:
            _send_to_dlq(dlq, rejected)
            stats["rejeitados"] = len(rejected)
    return stats


def run(idle_exit: float | None = None, batch_size: int = 500) -> Counter:
    """Processa até receber um sinal ou, com idle_exit, até ficar esse tempo sem mensagens."""
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    ensure_topics()
    total: Counter = Counter()
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP_ID,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    dlq = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})
    try:
        with psycopg.connect() as conn:
            ensure_schema(conn)
            # A ociosidade só conta depois que o grupo distribui as partições, o que pode
            # levar vários segundos em um broker recém-iniciado.
            last_message = None

            def on_assign(*_):
                nonlocal last_message
                last_message = time.monotonic()

            consumer.subscribe([TOPIC], on_assign=on_assign)
            while running:
                messages = consumer.consume(batch_size, timeout=1)
                if messages:
                    stats = handle_batch(messages, conn, dlq)
                    consumer.commit(asynchronous=False)
                    total += stats
                    log.info("lote de %s: %s", len(messages), dict(stats))
                    last_message = time.monotonic()
                elif idle_exit is not None and last_message is not None:
                    if time.monotonic() - last_message > idle_exit:
                        break
    finally:
        consumer.close()
    return total


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--idle-exit", type=float, help="encerra após N segundos sem mensagens")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    log.info("total: %s", dict(run(args.idle_exit)))


if __name__ == "__main__":
    main()
