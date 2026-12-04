import os
import uuid
from pathlib import Path

import pytest

from postgres_store import connect, migrate
import postgres_store
import outbox_relay

DSN = os.getenv("TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="Set TEST_POSTGRES_DSN to a disposable PostgreSQL database")


@pytest.fixture(scope="module", autouse=True)
def schema():
    os.environ["DATABASE_URL"] = DSN
    postgres_store.DATABASE_URL = DSN
    outbox_relay.DATABASE_URL = DSN
    migrate(DSN)
    migration = Path(__file__).parent / "postgres/migrations/002_outbox_relay.sql"
    with connect(DSN) as db:
        db.execute(migration.read_text(encoding="utf-8"))


def test_outbox_row_is_claimed_and_lease_prevents_second_claim():
    event_id = uuid.uuid4()
    with connect(DSN) as db:
        db.execute(
            """INSERT INTO event_outbox(event_id,topic,message_key,payload)
               VALUES (%s,'test.events','test-key',%s)""",
            (event_id, {"id": str(event_id)}),
        )
    first = outbox_relay.claim_batch(10)
    claimed = [row for row in first if str(row["event_id"]) == str(event_id)]
    assert len(claimed) == 1
    second = outbox_relay.claim_batch(10)
    assert str(event_id) not in {str(row["event_id"]) for row in second}
    assert outbox_relay.mark_published(str(event_id))


def test_failed_event_is_released_for_retry():
    event_id = uuid.uuid4()
    with connect(DSN) as db:
        db.execute(
            """INSERT INTO event_outbox(event_id,topic,message_key,payload,max_attempts)
               VALUES (%s,'test.events','test-key',%s,2)""",
            (event_id, {"id": str(event_id)}),
        )
    rows = outbox_relay.claim_batch(10)
    row = next(r for r in rows if str(r["event_id"]) == str(event_id))
    outbox_relay.record_failure(row, "synthetic broker unavailable")
    with connect(DSN) as db:
        state = db.execute("SELECT attempts,last_error FROM event_outbox WHERE event_id=%s",
                           (event_id,)).fetchone()
    assert state["attempts"] == 1
    assert state["last_error"] == "synthetic broker unavailable"
