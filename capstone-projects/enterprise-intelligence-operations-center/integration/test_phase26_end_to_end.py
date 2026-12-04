"""Phase 26 PostgreSQL-backed workflow integration test.

Requires a disposable database with TEST_POSTGRES_DSN. The action is simulated;
this test never calls an ERP, payment provider, or fulfillment system.
"""
from __future__ import annotations

import os
import uuid

import pytest

import outbox_relay
import postgres_store
from postgres_store import (
    connect, create_approval_request, decide_approval, execute_simulated_action,
    migrate,
)

DSN = os.getenv("TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(
    not DSN, reason="Set TEST_POSTGRES_DSN to a disposable PostgreSQL database"
)


@pytest.fixture(scope="module", autouse=True)
def database():
    postgres_store.DATABASE_URL = DSN
    outbox_relay.DATABASE_URL = DSN
    migrate(DSN)
    with connect(DSN) as db:
        for migration in ("002_outbox_relay.sql", "003_governance_privacy.sql"):
            from pathlib import Path
            sql = Path(__file__).parents[1] / "postgres" / "migrations" / migration
            db.execute(sql.read_text(encoding="utf-8"))


def test_approval_action_and_outbox_are_one_auditable_flow():
    suffix = uuid.uuid4().hex
    case_id = f"CASE-PHASE26-{suffix}"
    order_id = f"order-phase26-{suffix}"
    with connect(DSN) as db:
        db.execute(
            "INSERT INTO demo_orders(order_id,status,customer_id) VALUES (%s,'NEW',%s)",
            (order_id, f"customer-{suffix}"),
        )

    create_approval_request(case_id, order_id, dsn=DSN)
    approval_event = decide_approval(
        case_id, "alex.approver", "OPS_APPROVER", "APPROVED",
        "Phase 26 integration test approval", dsn=DSN,
    )
    action_result = execute_simulated_action(
        approval_event["id"], case_id, order_id, "reserve_inventory",
        "sam.operator", f"phase26-{suffix}", dsn=DSN,
    )

    assert action_result["data"]["executionMode"] == "SIMULATED_ONLY"
    assert action_result["data"]["currentStatus"] == "INVENTORY_RESERVED"
    assert action_result["data"]["approvalEventId"] == approval_event["id"]

    with connect(DSN) as db:
        order = db.execute(
            "SELECT status FROM demo_orders WHERE order_id=%s", (order_id,)
        ).fetchone()
        approval = db.execute(
            "SELECT decision FROM approval_decisions WHERE case_id=%s", (case_id,)
        ).fetchone()
        action = db.execute(
            "SELECT status FROM action_requests WHERE idempotency_key=%s",
            (f"phase26-{suffix}",),
        ).fetchone()
        outbox = db.execute(
            "SELECT count(*) AS n FROM event_outbox WHERE message_key=%s", (case_id,)
        ).fetchone()

    assert approval["decision"] == "APPROVED"
    assert action["status"] == "SUCCEEDED"
    assert order["status"] == "INVENTORY_RESERVED"
    # Approval and action completion each produce a durable outbox event.
    assert outbox["n"] >= 2
