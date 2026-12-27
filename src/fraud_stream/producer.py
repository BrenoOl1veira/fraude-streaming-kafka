"""Publica transações sintéticas. Uso: python -m fraud_stream.producer --events 5000

A cada 500 eventos entram: uma rajada de cartão clonado, um valor muito acima do
padrão, um evento inválido e um evento duplicado.
"""

import argparse
import json
import random
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from uuid import UUID

from confluent_kafka import Producer

from fraud_stream.config import BOOTSTRAP, TOPIC, ensure_topics

STATES = ["SP", "RJ", "MG", "BA", "PR", "PE"]
CYCLE = 500
N_CARDS = 300


def generate(n: int, start: datetime, seed: int = 42) -> Iterator[tuple[str, bytes]]:
    """Gera n ciclos regulares de eventos como pares (chave, valor)."""
    rng = random.Random(seed)
    cards = {
        f"card-{i:04d}": (rng.choice(STATES), rng.uniform(20, 200)) for i in range(1, N_CARDS + 1)
    }

    def event(card: str, amount: float, state: str, when: datetime) -> tuple[str, bytes]:
        body = {
            "event_id": str(UUID(int=rng.getrandbits(128), version=4)),
            "card_id": card,
            "amount": round(amount, 2),
            "state": state,
            "event_time": when.isoformat(),
        }
        return card, json.dumps(body).encode()

    for i in range(1, n + 1):
        now = start + timedelta(seconds=i)
        card = rng.choice(list(cards))
        state, base = cards[card]
        regular = event(card, base * rng.uniform(0.5, 1.5), state, now)
        yield regular

        if i % CYCLE == 100:
            other = next(s for s in STATES if s != state)
            for k in range(1, 7):
                yield event(card, base, other, now + timedelta(milliseconds=100 * k))
        elif i % CYCLE == 200:
            yield event(card, base * 100, state, now + timedelta(milliseconds=100))
        elif i % CYCLE == 300:
            yield card, b'{"card_id": "sem-os-outros-campos"}'
        elif i % CYCLE == 400:
            yield regular


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=None, help="padrão: aleatória")
    args = parser.parse_args()
    seed = args.seed if args.seed is not None else random.randrange(2**32)

    ensure_topics()
    failures = []
    producer = Producer(
        {"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "linger.ms": 20}
    )
    sent = 0
    # A chave é o cartão: todos os seus eventos caem na mesma partição, em ordem.
    for key, value in generate(args.events, datetime.now(UTC), seed):
        while True:
            try:
                producer.produce(
                    TOPIC, value, key, on_delivery=lambda err, _: err and failures.append(err)
                )
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
        sent += 1
    pending = producer.flush(30)
    if failures or pending:
        raise SystemExit(f"{len(failures) + pending} mensagens não foram entregues")
    print(f"{sent} mensagens publicadas em {TOPIC}")


if __name__ == "__main__":
    main()
