"""Consume order events with a local SQLite inbox for deduplication.

The inbox insert and business-side effect are represented by one SQLite
transaction. This is a teaching example for a single local database, not a
distributed transaction spanning Kafka and arbitrary services.
"""
from __future__ import annotations

import json
import os
import sqlite3
import signal

from confluent_kafka import Consumer, KafkaError

from event_app.reliability import event_identity

RUNNING = True


def stop(*_args) -> None:
    global RUNNING
    RUNNING = False


def initialise(database: sqlite3.Connection) -> None:
    database.execute("""
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id TEXT PRIMARY KEY,
            processed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)
    database.execute("""
        CREATE TABLE IF NOT EXISTS order_totals (
            order_id TEXT PRIMARY KEY,
            amount TEXT NOT NULL,
            currency TEXT NOT NULL
        )
    """)
    database.commit()


def process_once(database: sqlite3.Connection, event: dict) -> bool:
    """Apply the event once; return False when its ID was already processed."""
    event_id = event_identity(event)
    data = event.get("data") or {}
    order_id = data.get("orderId")
    amount = data.get("amount")
    currency = data.get("currency", "INR")
    if not order_id or not amount:
        raise ValueError("event data requires orderId and amount")

    try:
        with database:
            database.execute(
                "INSERT INTO processed_events(event_id) VALUES (?)", (event_id,)
            )
            database.execute(
                """INSERT INTO order_totals(order_id, amount, currency)
                   VALUES (?, ?, ?)
                   ON CONFLICT(order_id) DO UPDATE SET
                     amount=excluded.amount, currency=excluded.currency""",
                (order_id, str(amount), str(currency)),
            )
    except sqlite3.IntegrityError:
        return False
    return True


def main() -> None:
    global RUNNING
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    topic = os.getenv("KAFKA_TOPIC", "orders.events")
    database_path = os.getenv("INBOX_DB", "orders-inbox.sqlite")
    database = sqlite3.connect(database_path)
    initialise(database)

    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id": os.getenv("KAFKA_CONSUMER_GROUP", "order-idempotent-demo"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])
    print(f"Idempotent consumer listening on {topic}; inbox={database_path}")

    try:
        while RUNNING:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(message.error())

            event = json.loads(message.value().decode("utf-8"))
            applied = process_once(database, event)
            print(f"{'APPLIED' if applied else 'DUPLICATE'} event_id={event_identity(event)}")
            # Commit only after the SQLite transaction completed.
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
        database.close()


if __name__ == "__main__":
    main()
