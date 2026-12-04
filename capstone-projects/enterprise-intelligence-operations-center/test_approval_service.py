import sqlite3

import pytest

from approval_service import ApprovalError, ApprovalService


@pytest.fixture
def service(tmp_path):
    return ApprovalService(tmp_path / "approval.sqlite3")


def test_request_is_idempotent(service):
    first = service.create_request("CASE-event-1", "order-1")
    second = service.create_request("CASE-event-1", "order-1")
    assert first["request_id"] == second["request_id"]
    assert second["status"] == "PENDING"


def test_authorized_approval_is_audited_and_emitted_to_outbox(service):
    service.create_request("CASE-event-2", "order-2")
    event = service.decide("CASE-event-2", "alex.approver", "APPROVED", "Validated supporting documents")
    assert event["data"]["decision"] == "APPROVED"
    assert event["data"]["actionExecuted"] is False
    assert len(service.pending_outbox()) == 1
    assert service.get_status("CASE-event-2")["status"] == "APPROVED"


def test_unauthorized_identity_is_rejected(service):
    service.create_request("CASE-event-3", "order-3", "RISK_APPROVER")
    with pytest.raises(ApprovalError, match="not authorized"):
        service.decide("CASE-event-3", "alex.approver", "APPROVED", "Looks good")


def test_duplicate_same_decision_is_idempotent(service):
    service.create_request("CASE-event-4", "order-4")
    one = service.decide("CASE-event-4", "alex.approver", "APPROVED", "Reviewed")
    two = service.decide("CASE-event-4", "alex.approver", "APPROVED", "Reviewed")
    assert one == two
    assert len(service.pending_outbox()) == 1


def test_conflicting_second_decision_is_rejected(service):
    service.create_request("CASE-event-5", "order-5")
    service.decide("CASE-event-5", "alex.approver", "APPROVED", "Reviewed")
    with pytest.raises(ApprovalError, match="already has"):
        service.decide("CASE-event-5", "sam.admin", "REJECTED", "Changed my mind")


def test_audit_rows_cannot_be_updated_or_deleted(service):
    service.create_request("CASE-event-6", "order-6")
    service.decide("CASE-event-6", "alex.approver", "REJECTED", "Missing evidence")
    with sqlite3.connect(service.db_path) as db:
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE approval_audit SET reason='tampered'")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("DELETE FROM approval_audit")


def test_missing_request_and_blank_reason_fail(service):
    with pytest.raises(ApprovalError, match="not found"):
        service.decide("CASE-event-7", "alex.approver", "APPROVED", "ok")
    service.create_request("CASE-event-7", "order-7")
    with pytest.raises(ApprovalError, match="reason"):
        service.decide("CASE-event-7", "alex.approver", "APPROVED", " ")
