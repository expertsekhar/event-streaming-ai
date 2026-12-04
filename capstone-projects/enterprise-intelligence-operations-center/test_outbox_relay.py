import os
import uuid

import pytest

from postgres_store import connect, migrate
from outbox_relay import claim_batch, mark_published, record_failure

DSN = os.getenv("TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="Set TEST_POSTGRES_DSN to a disposable PostgreSQL database")


@pytest.fixture(scope="module", autouse=True)
def schema(monkeypatch_module=None):
    # Functions use DATABASE_URL; test runner should set it to the same disposable DSN.
    os.environ["DATABASE_URL"] = DSN
    migrate(DSN)


def test_outbox_row_is_claimed_and_lease_prevents_second_claim():
    event_id = uuid.uuid4()
    with connect(DSN) as db:
        db.execute(
            """INSERT INTO event_outbox(event_id,topic,message_key,payload)
               VALUES (%s,'test.events','test-key',%s)""",
            (event_id, {"id": str(event_id)}),
        )
    first = claim_batch(10)
    claimed = [row for row in first if str(row["event_id"]) == str(event_id)]
    assert len(claimed) == 1
    second = claim_batch(10)
    assert str(event_id) not in {str(row["event_id"]) for row in second}
    assert mark_published(str(event_id))


def test_failed_event_is_released_for_retry():
    event_id = uuid.uuid4()
    with connect(DSN) as db:
        db.execute(
            """INSERT INTO event_outbox(event_id,topic,message_key,payload,max_attempts)
               VALUES (%s,'test.events','test-key',%s,2)""",
            (event_id, {"id": str(event_id)}),
        )
    rows = claim_batch(10)
    row = next(r for r in rows if str(r["event_id"]) == str(event_id))
    record_failure(row, "synthetic broker unavailable")
    with connect(DSN) as db:
        state = db.execute("SELECT attempts,last_error FROM event_outbox WHERE event_id=%s",
                           (event_id,)).fetchone()
    assert state["attempts"] == 1
    assert state["last_error"] == "synthetic broker unavailable"
