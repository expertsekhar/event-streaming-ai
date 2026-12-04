import os
import uuid

import pytest

from postgres_store import (
    PersistenceError, create_approval_request, decide_approval,
    execute_simulated_action, migrate, connect
)

DSN = os.getenv("TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="Set TEST_POSTGRES_DSN to a disposable PostgreSQL database")


@pytest.fixture(scope="module", autouse=True)
def schema():
    migrate(DSN)


def test_approval_and_simulated_action_are_persisted_atomically():
    suffix = uuid.uuid4().hex[:10]
    case_id = f"CASE-{suffix}"
    order_id = "order-demo-001"
    # Isolate order state for each test run using a unique fixture row.
    with connect(DSN) as db:
        db.execute("INSERT INTO demo_orders(order_id,status,customer_id) VALUES (%s,'NEW','customer-test')",
                   (order_id + "-" + suffix,))
    order_id += "-" + suffix
    create_approval_request(case_id, order_id, dsn=DSN)
    event = decide_approval(case_id, "alex.approver", "OPS_APPROVER",
                            "APPROVED", "Reviewed test evidence", dsn=DSN)
    result = execute_simulated_action(
        event["id"], case_id, order_id, "reserve_inventory",
        "sam.operator", "idem-" + suffix, dsn=DSN
    )
    assert result["data"]["executionMode"] == "SIMULATED_ONLY"
    assert result["data"]["status"] == "SUCCEEDED"
    with connect(DSN) as db:
        row = db.execute("SELECT status FROM demo_orders WHERE order_id=%s", (order_id,)).fetchone()
        assert row["status"] == "INVENTORY_RESERVED"


def test_conflicting_idempotency_key_is_rejected():
    suffix = uuid.uuid4().hex[:10]
    case_id = f"CASE-{suffix}"
    order_id = "order-demo-002-" + suffix
    with connect(DSN) as db:
        db.execute("INSERT INTO demo_orders(order_id,status,customer_id) VALUES (%s,'NEW','customer-test')",
                   (order_id,))
    create_approval_request(case_id, order_id, dsn=DSN)
    event = decide_approval(case_id, "alex.approver", "OPS_APPROVER",
                            "APPROVED", "Reviewed test evidence", dsn=DSN)
    execute_simulated_action(event["id"], case_id, order_id, "reserve_inventory",
                             "sam.operator", "idem-conflict-" + suffix, dsn=DSN)
    with pytest.raises(PersistenceError):
        execute_simulated_action(event["id"], case_id, order_id, "mark_order_ready_for_review",
                                 "sam.operator", "idem-conflict-" + suffix, dsn=DSN)


def test_rejected_approval_cannot_execute_action():
    suffix = uuid.uuid4().hex[:10]
    case_id = f"CASE-{suffix}"
    order_id = "order-reject-" + suffix
    with connect(DSN) as db:
        db.execute("INSERT INTO demo_orders(order_id,status,customer_id) VALUES (%s,'NEW','customer-test')",
                   (order_id,))
    create_approval_request(case_id, order_id, dsn=DSN)
    event = decide_approval(case_id, "alex.approver", "OPS_APPROVER",
                            "REJECTED", "Risk threshold not met", dsn=DSN)
    with pytest.raises(PersistenceError):
        execute_simulated_action(event["id"], case_id, order_id, "reserve_inventory",
                                 "sam.operator", "idem-reject-" + suffix, dsn=DSN)
