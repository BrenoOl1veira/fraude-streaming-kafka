"""Regras de fraude: funções puras sobre a transação e o histórico recente do cartão."""

from collections.abc import Sequence
from datetime import timedelta

from fraud_stream.events import Transaction

# Quantidade de transações anteriores que as regras precisam receber.
HISTORY_SIZE = 20

VELOCITY_WINDOW = timedelta(seconds=60)
VELOCITY_LIMIT = 5
TRAVEL_WINDOW = timedelta(minutes=10)
SPIKE_FACTOR = 10
SPIKE_MIN_HISTORY = 5


def evaluate(tx: Transaction, history: Sequence[Transaction]) -> list[str]:
    """Devolve as regras violadas. O histórico não inclui a própria transação."""
    past = [h for h in history if h.event_time <= tx.event_time]
    violated = []

    recent = [h for h in past if tx.event_time - h.event_time <= VELOCITY_WINDOW]
    if len(recent) + 1 >= VELOCITY_LIMIT:
        violated.append("velocidade")

    if any(h.state != tx.state and tx.event_time - h.event_time <= TRAVEL_WINDOW for h in past):
        violated.append("viagem_impossivel")

    if len(past) >= SPIKE_MIN_HISTORY:
        average = sum(h.amount for h in past) / len(past)
        if tx.amount > average * SPIKE_FACTOR:
            violated.append("valor_atipico")

    return violated
