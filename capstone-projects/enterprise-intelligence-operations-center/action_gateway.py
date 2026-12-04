"""Local-only, approval-gated action gateway for synthetic enterprise fixtures.

This module never calls an ERP, payment, inventory, or external service.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

DB_PATH = Path(os.getenv("ACTION_GATEWAY_DB", "data/action-gateway.sqlite3"))
APPROVAL_MAX_AGE_SECONDS = 3600
# Synthetic identity directory for the lab only. Replace with verified IAM claims in production.
DEMO_IDENTITIES = {
    "alex.approver": {"roles": {"OPS_APPROVER"}, "active": True},
    "sam.operator": {"roles": {"OPS_OPERATOR"}, "active": True},
}
ACTIONS = {
    "reserve_inventory": {"role": "OPS_OPERATOR", "status": "INVENTORY_RESERVED"},
    "mark_order_ready_for_review": {"role": "OPS_OPERATOR", "status": "READY_FOR_REVIEW"},
    "create_fulfillment_request": {"role": "OPS_OPERATOR", "status": "FULFILLMENT_REQUESTED"},
}
FIXTURES = {
    "order-demo-001": {"status": "NEW", "customer_id": "customer-demo-001"},
    "order-demo-002": {"status": "NEW", "customer_id": "customer-demo-002"},
}
ALLOWED_TRANSITIONS = {
    "NEW": {"INVENTORY_RESERVED", "READY_FOR_REVIEW"},
    "INVENTORY_RESERVED": {"READY_FOR_REVIEW", "FULFILLMENT_REQUESTED"},
    "READY_FOR_REVIEW": {"FULFILLMENT_REQUESTED"},
}


class GatewayError(ValueError):
    pass


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def connect(path: Path = DB_PATH) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def initialize(path: Path = DB_PATH) -> None:
    with connect(path) as db:
        db.executescript("""
        CREATE TABLE IF NOT EXISTS orders (
            order_id TEXT PRIMARY KEY, status TEXT NOT NULL, customer_id TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS action_requests (
            request_id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE,
            payload_hash TEXT NOT NULL, case_id TEXT NOT NULL, approval_event_id TEXT NOT NULL,
            order_id TEXT NOT NULL, action TEXT NOT NULL, requested_by TEXT NOT NULL,
            status TEXT NOT NULL, result_json TEXT NOT NULL, created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS audit_log (
            audit_id INTEGER PRIMARY KEY AUTOINCREMENT, request_id TEXT NOT NULL,
            case_id TEXT NOT NULL, event_type TEXT NOT NULL, actor_id TEXT NOT NULL,
            details_json TEXT NOT NULL, created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS outbox (
            event_id TEXT PRIMARY KEY, topic TEXT NOT NULL, payload_json TEXT NOT NULL,
            published INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL
        );
        CREATE TRIGGER IF NOT EXISTS audit_no_update BEFORE UPDATE ON audit_log
        BEGIN SELECT RAISE(ABORT, 'audit log is append-only'); END;
        CREATE TRIGGER IF NOT EXISTS audit_no_delete BEFORE DELETE ON audit_log
        BEGIN SELECT RAISE(ABORT, 'audit log is append-only'); END;
        """)
        for order_id, order in FIXTURES.items():
            db.execute("INSERT OR IGNORE INTO orders VALUES (?, ?, ?)",
                       (order_id, order["status"], order["customer_id"]))


def _audit(db: sqlite3.Connection, request_id: str, case_id: str,
           event_type: str, actor: str, details: dict[str, Any]) -> None:
    db.execute("""INSERT INTO audit_log
        (request_id,case_id,event_type,actor_id,details_json,created_at)
        VALUES (?,?,?,?,?,?)""",
        (request_id, case_id, event_type, actor,
         json.dumps(details, sort_keys=True), utcnow().isoformat()))


def execute_action(approval: dict[str, Any], request: dict[str, Any],
                   path: Path = DB_PATH, now: datetime | None = None) -> dict[str, Any]:
    """Validate an approval and perform one synthetic state transition atomically."""
    initialize(path)
    now = now or utcnow()
    required_approval = {"eventId", "caseId", "decision", "actorId", "role",
                         "reason", "issuedAt"}
    if not required_approval.issubset(approval):
        raise GatewayError("Approval event is missing required fields")
    if approval["decision"] != "APPROVED":
        raise GatewayError("Only an APPROVED decision can authorize an action")
    if not str(approval["reason"]).strip():
        raise GatewayError("Approval reason is required")
    try:
        issued = datetime.fromisoformat(str(approval["issuedAt"]).replace("Z", "+00:00"))
        if issued.tzinfo is None:
            raise ValueError("timezone required")
    except ValueError as exc:
        raise GatewayError("Approval issuedAt must be timezone-aware ISO-8601") from exc
    age = (now - issued.astimezone(timezone.utc)).total_seconds()
    if age < -60 or age > APPROVAL_MAX_AGE_SECONDS:
        raise GatewayError("Approval is expired or issued in the future")

    identity = DEMO_IDENTITIES.get(approval["actorId"])
    if not identity or not identity["active"] or approval["role"] not in identity["roles"]:
        raise GatewayError("Approver identity or role is not authorized by demo IAM")

    required_request = {"caseId", "orderId", "action", "requestedBy", "idempotencyKey"}
    if not required_request.issubset(request):
        raise GatewayError("Action request is missing required fields")
    if request["caseId"] != approval["caseId"]:
        raise GatewayError("Approval case ID does not match action request")
    action = ACTIONS.get(request["action"])
    if not action:
        raise GatewayError("Action is not in the gateway allowlist")
    operator = DEMO_IDENTITIES.get(request["requestedBy"])
    if not operator or not operator["active"] or action["role"] not in operator["roles"]:
        raise GatewayError("Requester is not authorized for this action")
    key = str(request["idempotencyKey"]).strip()
    if not key or len(key) > 200:
        raise GatewayError("A valid idempotency key is required")

    canonical = json.dumps({**request, "approvalEventId": approval["eventId"]},
                           sort_keys=True, separators=(",", ":"))
    payload_hash = hashlib.sha256(canonical.encode()).hexdigest()
    with connect(path) as db:
        prior = db.execute("SELECT * FROM action_requests WHERE idempotency_key=?",
                           (key,)).fetchone()
        if prior:
            if prior["payload_hash"] != payload_hash:
                raise GatewayError("Idempotency key was reused with a different payload")
            return json.loads(prior["result_json"])

        order = db.execute("SELECT * FROM orders WHERE order_id=?",
                           (request["orderId"],)).fetchone()
        if not order:
            raise GatewayError("Order does not exist in synthetic fixture store")
        next_status = action["status"]
        if next_status not in ALLOWED_TRANSITIONS.get(order["status"], set()):
            raise GatewayError(f"Invalid order transition: {order['status']} -> {next_status}")

        request_id = str(uuid.uuid4())
        result = {
            "eventId": str(uuid.uuid4()), "eventType": "enterprise.action.completed.v1",
            "requestId": request_id, "caseId": request["caseId"],
            "approvalEventId": approval["eventId"], "orderId": request["orderId"],
            "action": request["action"], "previousStatus": order["status"],
            "currentStatus": next_status, "status": "SUCCEEDED",
            "actionExecuted": True, "executionMode": "SIMULATED_ONLY",
            "executedAt": now.isoformat(),
        }
        db.execute("""INSERT INTO action_requests VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                   (request_id, key, payload_hash, request["caseId"], approval["eventId"],
                    request["orderId"], request["action"], request["requestedBy"],
                    "SUCCEEDED", json.dumps(result, sort_keys=True), now.isoformat()))
        db.execute("UPDATE orders SET status=? WHERE order_id=?",
                   (next_status, request["orderId"]))
        _audit(db, request_id, request["caseId"], "ACTION_EXECUTED",
               request["requestedBy"], {"action": request["action"],
               "approvalEventId": approval["eventId"], "orderId": request["orderId"]})
        db.execute("INSERT INTO outbox VALUES (?,?,?,0,?)",
                   (result["eventId"], "enterprise.ops.actions.results",
                    json.dumps(result, sort_keys=True), now.isoformat()))
        return result


def compensate(request_id: str, actor_id: str, path: Path = DB_PATH) -> dict[str, Any]:
    """Demonstrate a compensating transition in the synthetic store; never external."""
    identity = DEMO_IDENTITIES.get(actor_id)
    if not identity or not identity["active"] or "OPS_APPROVER" not in identity["roles"]:
        raise GatewayError("Compensation requires an authorized demo approver")
    with connect(path) as db:
        row = db.execute("SELECT * FROM action_requests WHERE request_id=?",
                         (request_id,)).fetchone()
        if not row or row["status"] != "SUCCEEDED":
            raise GatewayError("No successful action is available to compensate")
        result = json.loads(row["result_json"])
        order = db.execute("SELECT * FROM orders WHERE order_id=?",
                           (row["order_id"],)).fetchone()
        if not order or order["status"] != result["currentStatus"]:
            raise GatewayError("Order state changed; compensation requires reconciliation")
        previous = result["previousStatus"]
        db.execute("UPDATE orders SET status=? WHERE order_id=?", (previous, row["order_id"]))
        db.execute("UPDATE action_requests SET status='COMPENSATED' WHERE request_id=?",
                   (request_id,))
        _audit(db, request_id, row["case_id"], "ACTION_COMPENSATED", actor_id,
               {"restoredStatus": previous, "orderId": row["order_id"]})
        event = {"eventId": str(uuid.uuid4()), "eventType": "enterprise.action.compensated.v1",
                 "requestId": request_id, "caseId": row["case_id"],
                 "orderId": row["order_id"], "status": "COMPENSATED",
                 "actionExecuted": True, "executionMode": "SIMULATED_ONLY"}
        db.execute("INSERT INTO outbox VALUES (?,?,?,0,?)",
                   (event["eventId"], "enterprise.ops.actions.results",
                    json.dumps(event, sort_keys=True), utcnow().isoformat()))
        return event


def publish_outbox(path: Path = DB_PATH) -> list[dict[str, Any]]:
    """Return pending events for a lab publisher; mark delivered only after caller confirms."""
    with connect(path) as db:
        rows = db.execute("SELECT * FROM outbox WHERE published=0 ORDER BY created_at").fetchall()
        return [{"eventId": r["event_id"], "topic": r["topic"],
                 "payload": json.loads(r["payload_json"])} for r in rows]


def mark_published(event_id: str, path: Path = DB_PATH) -> None:
    with connect(path) as db:
        db.execute("UPDATE outbox SET published=1 WHERE event_id=?", (event_id,))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init")
    execute = sub.add_parser("execute")
    execute.add_argument("--approval-json", required=True)
    execute.add_argument("--request-json", required=True)
    args = parser.parse_args()
    if args.command == "init":
        initialize()
        print(f"Initialized {DB_PATH}")
    else:
        result = execute_action(json.loads(args.approval_json), json.loads(args.request_json))
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
