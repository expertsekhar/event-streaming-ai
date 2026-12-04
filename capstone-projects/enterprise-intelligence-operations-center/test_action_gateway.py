import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from action_gateway import (
    GatewayError, connect, compensate, execute_action, initialize, publish_outbox
)


@pytest.fixture
def db_path(tmp_path):
    path = tmp_path / "gateway.sqlite3"
    initialize(path)
    return path


def approval(**overrides):
    data = {
        "eventId": "approval-event-001", "caseId": "CASE-001",
        "decision": "APPROVED", "actorId": "alex.approver",
        "role": "OPS_APPROVER", "reason": "Reviewed policy and evidence",
        "issuedAt": datetime.now(timezone.utc).isoformat(),
    }
    data.update(overrides)
    return data


def request(**overrides):
    data = {
        "caseId": "CASE-001", "orderId": "order-demo-001",
        "action": "reserve_inventory", "requestedBy": "sam.operator",
        "idempotencyKey": "idem-001",
    }
    data.update(overrides)
    return data


def test_executes_allowlisted_action_and_emits_outbox(db_path):
    result = execute_action(approval(), request(), db_path)
    assert result["status"] == "SUCCEEDED"
    assert result["currentStatus"] == "INVENTORY_RESERVED"
    assert result["executionMode"] == "SIMULATED_ONLY"
    assert len(publish_outbox(db_path)) == 1


def test_rejects_unapproved_decision(db_path):
    with pytest.raises(GatewayError):
        execute_action(approval(decision="REJECTED"), request(), db_path)


def test_rejects_wrong_approver_role(db_path):
    with pytest.raises(GatewayError):
        execute_action(approval(role="OPS_OPERATOR"), request(), db_path)


def test_rejects_expired_approval(db_path):
    old = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    with pytest.raises(GatewayError):
        execute_action(approval(issuedAt=old), request(), db_path)


def test_rejects_case_mismatch(db_path):
    with pytest.raises(GatewayError):
        execute_action(approval(), request(caseId="CASE-OTHER"), db_path)


def test_rejects_unknown_action(db_path):
    with pytest.raises(GatewayError):
        execute_action(approval(), request(action="issue_refund"), db_path)


def test_rejects_unauthorized_operator(db_path):
    with pytest.raises(GatewayError):
        execute_action(approval(), request(requestedBy="alex.approver"), db_path)


def test_idempotent_replay_returns_same_result(db_path):
    first = execute_action(approval(), request(), db_path)
    second = execute_action(approval(), request(), db_path)
    assert first == second
    assert len(publish_outbox(db_path)) == 1


def test_conflicting_idempotency_reuse_rejected(db_path):
    execute_action(approval(), request(), db_path)
    with pytest.raises(GatewayError):
        execute_action(approval(), request(action="mark_order_ready_for_review"), db_path)


def test_compensation_is_audited_and_emits_event(db_path):
    result = execute_action(approval(), request(), db_path)
    compensated = compensate(result["requestId"], "alex.approver", db_path)
    assert compensated["status"] == "COMPENSATED"
    assert len(publish_outbox(db_path)) == 2


def test_audit_log_is_append_only(db_path):
    result = execute_action(approval(), request(), db_path)
    with connect(db_path) as db:
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE audit_log SET actor_id='tampered'")
