"""Leased PostgreSQL outbox relay with bounded retry and dead-letter routing.

Delivery is at-least-once across PostgreSQL and Kafka. A crash after Kafka
acknowledgement but before marking the row published can cause a duplicate.
Consumers must deduplicate using the stable event ID.
"""
from __future__ import annotations

import json
import os
import socket
import time
import uuid
from typing import Any

import psycopg
from psycopg.rows import dict_row
from confluent_kafka import Producer

from postgres_store import DATABASE_URL, PersistenceError

RELAY_ID = os.getenv("OUTBOX_RELAY_ID", f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}")
LEASE_SECONDS = int(os.getenv("OUTBOX_LEASE_SECONDS", "60"))
BATCH_SIZE = int(os.getenv("OUTBOX_BATCH_SIZE", "50"))
MAX_BACKOFF_SECONDS = int(os.getenv("OUTBOX_MAX_BACKOFF_SECONDS", "900"))


def db_connect():
    if not DATABASE_URL:
        raise PersistenceError("Set DATABASE_URL")
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


def claim_batch(limit: int = BATCH_SIZE) -> list[dict[str, Any]]:
    """Atomically lease due rows. Expired leases are eligible for reclamation."""
    if not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    with db_connect() as conn:
        rows = conn.execute(
            """WITH candidates AS (
                 SELECT event_id FROM event_outbox
                 WHERE published_at IS NULL
                   AND next_attempt_at <= now()
                   AND (locked_until IS NULL OR locked_until < now())
                 ORDER BY created_at
                 FOR UPDATE SKIP LOCKED
                 LIMIT %s
               )
               UPDATE event_outbox AS o
               SET lock_owner=%s,
                   locked_until=now() + (%s * interval '1 second')
               FROM candidates c
               WHERE o.event_id=c.event_id
               RETURNING o.event_id,o.topic,o.message_key,o.payload,o.attempts,o.max_attempts""",
            (limit, RELAY_ID, LEASE_SECONDS),
        ).fetchall()
        return rows


def mark_published(event_id: str) -> bool:
    with db_connect() as conn:
        row = conn.execute(
            """UPDATE event_outbox
               SET published_at=now(), attempts=attempts+1,
                   lock_owner=NULL, locked_until=NULL, last_error=NULL
               WHERE event_id=%s AND lock_owner=%s AND published_at IS NULL
               RETURNING event_id""",
            (event_id, RELAY_ID),
        ).fetchone()
        return row is not None


def record_failure(row: dict[str, Any], error: str) -> None:
    """Back off and release lease, or move exhausted events to dead letters."""
    attempts = int(row["attempts"]) + 1
    event_id = row["event_id"]
    message = error[:2000]
    with db_connect() as conn:
        if attempts >= int(row["max_attempts"]):
            conn.execute(
                """INSERT INTO event_outbox_dead_letters
                   (event_id,topic,message_key,payload,attempts,last_error)
                   VALUES (%s,%s,%s,%s,%s,%s)
                   ON CONFLICT (event_id) DO NOTHING""",
                (event_id, row["topic"], row["message_key"], row["payload"], attempts, message),
            )
            conn.execute(
                """UPDATE event_outbox
                   SET attempts=%s,last_error=%s,lock_owner=NULL,locked_until=NULL,
                       next_attempt_at='infinity'
                   WHERE event_id=%s AND lock_owner=%s AND published_at IS NULL""",
                (attempts, message, event_id, RELAY_ID),
            )
        else:
            delay = min(MAX_BACKOFF_SECONDS, 2 ** min(attempts, 10))
            conn.execute(
                """UPDATE event_outbox
                   SET attempts=%s,last_error=%s,
                       next_attempt_at=now() + (%s * interval '1 second'),
                       lock_owner=NULL,locked_until=NULL
                   WHERE event_id=%s AND lock_owner=%s AND published_at IS NULL""",
                (attempts, message, delay, event_id, RELAY_ID),
            )


def publish_one(producer: Producer, row: dict[str, Any]) -> None:
    delivered = {"ok": False, "error": None}

    def callback(error, _message):
        delivered["ok"] = error is None
        delivered["error"] = str(error) if error else None

    payload = row["payload"]
    if not isinstance(payload, str):
        payload = json.dumps(payload, separators=(",", ":"), default=str)
    producer.produce(
        row["topic"],
        key=row["message_key"].encode("utf-8"),
        value=payload.encode("utf-8"),
        headers=[("event_id", str(row["event_id"]))],
        on_delivery=callback,
    )
    remaining = producer.flush(30)
    if remaining or not delivered["ok"]:
        raise RuntimeError(delivered["error"] or f"Kafka delivery pending; {remaining} message(s) remain")
    if not mark_published(str(row["event_id"])):
        raise RuntimeError("Outbox lease was lost before marking event published")


def run_once(producer: Producer) -> tuple[int, int]:
    rows = claim_batch()
    succeeded = failed = 0
    for row in rows:
        try:
            publish_one(producer, row)
            succeeded += 1
        except Exception as exc:
            record_failure(row, str(exc))
            failed += 1
    return succeeded, failed


def main() -> None:
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    producer = Producer({
        "bootstrap.servers": brokers,
        "client.id": f"postgres-outbox-{RELAY_ID}",
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 30000,
    })
    poll_seconds = float(os.getenv("OUTBOX_POLL_SECONDS", "2"))
    print(f"Outbox relay {RELAY_ID} started; brokers={brokers}")
    try:
        while True:
            ok, failed = run_once(producer)
            if ok or failed:
                print(json.dumps({"published": ok, "failed": failed}))
            if not ok and not failed:
                time.sleep(poll_seconds)
    except KeyboardInterrupt:
        producer.flush(10)


if __name__ == "__main__":
    main()
