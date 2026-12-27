"""Contrato do evento de transação e sua validação."""

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from uuid import UUID


class InvalidEvent(ValueError):
    """O evento não respeita o contrato e deve ir para a fila de rejeitados."""


@dataclass(frozen=True)
class Transaction:
    event_id: UUID
    card_id: str
    amount: Decimal
    state: str
    event_time: datetime


def parse(raw: bytes | None) -> Transaction:
    if raw is None:
        raise InvalidEvent("mensagem vazia")
    try:
        data = json.loads(raw)
    except ValueError as exc:
        raise InvalidEvent("JSON inválido") from exc
    if not isinstance(data, dict):
        raise InvalidEvent("o evento deve ser um objeto JSON")

    try:
        event_id = UUID(data["event_id"])
        card_id, state = data["card_id"], data["state"]
        amount = Decimal(str(data["amount"]))
        event_time = datetime.fromisoformat(data["event_time"])
    except KeyError as exc:
        raise InvalidEvent(f"campo ausente: {exc.args[0]}") from exc
    except (InvalidOperation, ValueError, TypeError, AttributeError) as exc:
        raise InvalidEvent("campo com formato inválido") from exc

    if not isinstance(card_id, str) or not card_id or "\x00" in card_id:
        raise InvalidEvent("card_id inválido")
    if not isinstance(state, str) or len(state) != 2 or not state.isalpha():
        raise InvalidEvent("state deve ter duas letras")
    if not amount.is_finite() or not 0 < amount < Decimal("1e10"):
        raise InvalidEvent("amount fora do intervalo aceito")
    if event_time.tzinfo is None:
        raise InvalidEvent("event_time sem fuso horário")
    return Transaction(event_id, card_id, amount, state.upper(), event_time)
