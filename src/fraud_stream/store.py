"""Persistência no PostgreSQL. Quem chama controla a transação."""

import psycopg

from fraud_stream.events import Transaction
from fraud_stream.rules import HISTORY_SIZE, evaluate

DDL = """
CREATE TABLE IF NOT EXISTS transactions (
    event_id     uuid PRIMARY KEY,
    card_id      text           NOT NULL,
    amount       numeric(12, 2) NOT NULL,
    state        char(2)        NOT NULL,
    event_time   timestamptz    NOT NULL,
    processed_at timestamptz    NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS transactions_card_time
    ON transactions (card_id, event_time DESC);
CREATE TABLE IF NOT EXISTS fraud_alerts (
    event_id   uuid        NOT NULL REFERENCES transactions,
    rule       text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, rule)
);
"""

INSERT = """
INSERT INTO transactions (event_id, card_id, amount, state, event_time)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""

HISTORY = """
SELECT event_id, card_id, amount, state, event_time
FROM transactions
WHERE card_id = %s AND event_time <= %s AND event_id <> %s
ORDER BY event_time DESC
LIMIT %s
"""


def ensure_schema(conn: psycopg.Connection) -> None:
    conn.execute(DDL)
    conn.commit()


def process(conn: psycopg.Connection, tx: Transaction) -> list[str] | None:
    """Grava a transação e seus alertas. Devolve None se ela já tinha sido processada."""
    inserted = conn.execute(
        INSERT, (tx.event_id, tx.card_id, tx.amount, tx.state, tx.event_time)
    ).rowcount
    if not inserted:
        return None

    rows = conn.execute(HISTORY, (tx.card_id, tx.event_time, tx.event_id, HISTORY_SIZE)).fetchall()
    violated = evaluate(tx, [Transaction(*row) for row in rows])
    for rule in violated:
        conn.execute(
            "INSERT INTO fraud_alerts (event_id, rule) VALUES (%s, %s)", (tx.event_id, rule)
        )
    return violated
