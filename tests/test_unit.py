import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest

from fraud_stream.events import InvalidEvent, Transaction, parse
from fraud_stream.producer import generate
from fraud_stream.rules import evaluate

NOW = datetime(2025, 1, 1, 12, tzinfo=UTC)
VALID = {
    "event_id": "7f1f2c3e-52a4-4b8e-9d57-3a3f0f0b8a11",
    "card_id": "card-1",
    "amount": 10.5,
    "state": "sp",
    "event_time": "2025-01-01T12:00:00+00:00",
}


def tx(seconds_ago=0, amount="100", state="SP"):
    when = NOW - timedelta(seconds=seconds_ago)
    return Transaction(uuid4(), "card-1", Decimal(amount), state, when)


def test_parse_valid_event():
    parsed = parse(json.dumps(VALID).encode())
    assert (parsed.amount, parsed.state, parsed.event_time) == (Decimal("10.5"), "SP", NOW)


@pytest.mark.parametrize(
    "raw",
    [
        None,
        b"nao e json",
        b"\xff\xfe\x00",
        b"[]",
        *(
            json.dumps({**VALID, **change}).encode()
            for change in (
                {"event_id": "x"},
                {"event_id": 5},
                {"card_id": ""},
                {"card_id": "a\x00b"},
                {"amount": -1},
                {"amount": "NaN"},
                {"amount": None},
                {"state": "SPO"},
                {"event_time": "2025-01-01T12:00:00"},
            )
        ),
        json.dumps({k: v for k, v in VALID.items() if k != "amount"}).encode(),
    ],
)
def test_parse_rejects_invalid_events(raw):
    with pytest.raises(InvalidEvent):
        parse(raw)


def test_normal_purchase_raises_no_alert():
    assert evaluate(tx(), [tx(3600 * i) for i in range(1, 11)]) == []


def test_velocity_counts_only_the_window():
    assert evaluate(tx(), [tx(s) for s in (10, 20, 30, 60)]) == ["velocidade"]
    assert evaluate(tx(), [tx(s) for s in (10, 20, 30, 61)]) == []


def test_impossible_travel_depends_on_the_interval():
    assert evaluate(tx(), [tx(300, state="BA")]) == ["viagem_impossivel"]
    assert evaluate(tx(), [tx(601, state="BA")]) == []


def test_spike_needs_enough_history():
    history = [tx(3600 * i, amount="10") for i in range(1, 6)]
    assert evaluate(tx(amount="101"), history) == ["valor_atipico"]
    assert evaluate(tx(amount="100"), history) == []
    assert evaluate(tx(amount="101"), history[:4]) == []


def test_future_transactions_are_ignored():
    assert evaluate(tx(), [tx(-10, state="BA")]) == []


def test_generator_is_reproducible():
    assert list(generate(500, NOW, seed=1)) == list(generate(500, NOW, seed=1))
    assert list(generate(500, NOW, seed=1)) != list(generate(500, NOW, seed=2))
