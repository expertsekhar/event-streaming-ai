"""Example PostgreSQL inbox deduplication primitive for Kafka consumers.

Call record_once() inside the same PostgreSQL transaction as the consumer's
database business update. A duplicate event returns False and must be skipped.
"""
from __future__ import annotations

import os
import psycopg

from postgres_store import DATABASE_URL, PersistenceError


def record_once(consumer_name: str, event_id: str, dsn: str | None = None) -> bool:
    target = dsn or DATABASE_URL
    if not target:
        raise PersistenceError("Set DATABASE_URL")
    if not consumer_name.strip() or not event_id.strip():
        raise ValueError("consumer_name and event_id are required")
    with psycopg.connect(target) as conn:
        inserted = conn.execute(
            """INSERT INTO consumer_inbox(consumer_name,event_id)
               VALUES (%s,%s) ON CONFLICT DO NOTHING
               RETURNING event_id""",
            (consumer_name, event_id),
        ).fetchone()
        return inserted is not None
