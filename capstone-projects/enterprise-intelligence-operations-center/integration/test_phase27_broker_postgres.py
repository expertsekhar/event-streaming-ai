"""Broker-backed Phase 27 tests.

Requires disposable PostgreSQL and Kafka services:
TEST_POSTGRES_DSN=postgresql://...
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
"""
from __future__ import annotations

import json
import os
import time
import uuid
import sys
from pathlib import Path

CAPSTONE_DIR = Path(__file__).resolve().parents[1]
if str(CAPSTONE_DIR) not in sys.path:
    sys.path.insert(0, str(CAPSTONE_DIR))

import psycopg
import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

import outbox_relay
import postgres_store

DSN = os.getenv("TEST_POSTGRES_DSN")
BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
pytestmark = pytest.mark.skipif(
    not DSN or not BROKERS,
    reason="Set TEST_POSTGRES_DSN and KAFKA_BOOTSTRAP_SERVERS for broker-backed tests",
)


@pytest.fixture(scope="module", autouse=True)
def database_schema():
    postgres_store.DATABASE_URL = DSN
    outbox_relay.DATABASE_URL = DSN
    outbox_relay.RELAY_ID = f"phase27-{uuid.uuid4().hex[:10]}"
    root = Path(__file__).parent
    with psycopg.connect(DSN) as db:
        for name in ("000_demo_orders.sql", "001_initial.sql",
                     "002_outbox_relay.sql", "003_governance_privacy.sql"):
            db.execute((root / "postgres/migrations" / name).read_text(encoding="utf-8"))


def _topic(name: str) -> None:
    admin = AdminClient({"bootstrap.servers": BROKERS})
    futures = admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])
    for future in futures.values():
        future.result(20)


def _consume(consumer: Consumer, count: int, timeout: float = 30.0):
    messages = []
    deadline = time.monotonic() + timeout
    while len(messages) < count and time.monotonic() < deadline:
        message = consumer.poll(0.5)
        if message is None:
            continue
        if message.error():
            raise AssertionError(str(message.error()))
        messages.append(message)
    assert len(messages) == count, f"Expected {count} Kafka records, received {len(messages)}"
    return messages


def test_postgres_outbox_acknowledgement_and_duplicate_consumer_inbox():
    """Publish a persisted outbox event, then replay it and prove DB effect is once-only."""
    suffix = uuid.uuid4().hex
    topic = f"phase27.outbox.{suffix}"
    event_id = str(uuid.uuid4())
    _topic(topic)
    payload = {"id": event_id, "type": "phase27.integration.test", "data": {"amount": 17}}
    with psycopg.connect(DSN) as db:
        db.execute(
            """INSERT INTO event_outbox(event_id,topic,message_key,payload)
               VALUES (%s,%s,%s,%s)""",
            (event_id, topic, suffix, json.dumps(payload)),
        )

    claimed = [r for r in outbox_relay.claim_batch(20) if str(r["event_id"]) == event_id]
    assert len(claimed) == 1
    producer = Producer({"bootstrap.servers": BROKERS, "enable.idempotence": True, "acks": "all"})
    outbox_relay.publish_one(producer, claimed[0])

    with psycopg.connect(DSN) as db:
        state = db.execute(
            "SELECT published_at, attempts FROM event_outbox WHERE event_id=%s", (event_id,)
        ).fetchone()
    assert state is not None and state[0] is not None
    assert state[1] >= 1

    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": f"phase27-{suffix}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])
    try:
        first = _consume(consumer, 1)[0]
        assert json.loads(first.value())["id"] == event_id

        # Simulate the outbox crash window: Kafka acknowledged, but the same
        # logical event is delivered again. The inbox and business update share
        # one PostgreSQL transaction, so a duplicate cannot repeat the effect.
        producer.produce(topic, key=suffix, value=json.dumps(payload).encode("utf-8"))
        assert producer.flush(20) == 0
        second = _consume(consumer, 1)[0]
        assert json.loads(second.value())["id"] == event_id

        with psycopg.connect(DSN) as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS phase27_effects (
                    event_id TEXT PRIMARY KEY, applied_count INTEGER NOT NULL
                )
            """)
        applied = 0
        for message in (first, second):
            with psycopg.connect(DSN) as db:
                inserted = db.execute(
                    """INSERT INTO consumer_inbox(consumer_name,event_id)
                       VALUES (%s,%s) ON CONFLICT DO NOTHING RETURNING event_id""",
                    (f"phase27-{suffix}", event_id),
                ).fetchone()
                if inserted:
                    db.execute(
                        """INSERT INTO phase27_effects(event_id,applied_count)
                           VALUES (%s,1)
                           ON CONFLICT (event_id) DO UPDATE
                           SET applied_count=phase27_effects.applied_count+1""",
                        (event_id,),
                    )
                    applied += 1
            # Commit the Kafka offset only after the PostgreSQL transaction commits.
            consumer.commit(message=message, asynchronous=False)
        assert applied == 1
        with psycopg.connect(DSN) as db:
            row = db.execute(
                "SELECT applied_count FROM phase27_effects WHERE event_id=%s", (event_id,)
            ).fetchone()
        assert row == (1,)
    finally:
        consumer.close()
        producer.flush(10)
