"""PostgreSQL persistence primitives for the Phase 14 capstone.

Requires psycopg 3. This module deliberately accepts verified identity claims
from its caller; it does not authenticate users or validate signed tokens.
"""
from __future__ import annotations

import hashlib
import json
import os
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

DATABASE_URL = os.getenv("DATABASE_URL", "")
APPROVAL_TOPIC = "enterprise.ops.approvals"
ACTION_RESULT_TOPIC = "enterprise.ops.actions.results"

# Synthetic fixtures and demo roles only. Production must inject verified IAM claims.
DEMO_IDENTITIES = {
    "alex.approver": {"OPS_APPROVER"},
    "sam.operator": {"OPS_OPERATOR"},
}
ACTION_ALLOWLIST = {
    "reserve_inventory": ("OPS_OPERATOR", "INVENTORY_RESERVED"),
    "mark_order_ready_for_review": ("OPS_OPERATOR", "READY_FOR_REVIEW"),
    "create_fulfillment_request": ("OPS_OPERATOR", "FULFILLMENT_REQUESTED"),
}
ORDER_TRANSITIONS = {
    "NEW": {"INVENTORY_RESERVED", "READY_FOR_REVIEW"},
    "INVENTORY_RESERVED": {"READY_FOR_REVIEW", "FULFILLMENT_REQUESTED"},
    "READY_FOR_REVIEW": {"FULFILLMENT_REQUESTED"},
}
DEMO_ORDERS = {
    "order-demo-001": ("NEW", "customer-demo-001"),
    "order-demo-002": ("NEW", "customer-demo-002"),
}


class PersistenceError(ValueError):
    pass


def connect(dsn: str | None = None):
    target = dsn or DATABASE_URL
    if not target:
        raise PersistenceError("Set DATABASE_URL to a PostgreSQL connection string")
    return psycopg.connect(target, row_factory=dict_row)


def apply_migration(dsn: str | None = None,
                    migration: str | Path | None = None) -> None:
    path = Path(migration) if migration else Path(__file__).parent / "postgres/migrations/001_initial.sql"
    sql = path.read_text(encoding="utf-8")
    with connect(dsn) as conn:
        conn.execute(sql)
        for order_id, (status, customer_id) in DEMO_ORDERS.items():
            conn.execute(
                """INSERT INTO demo_orders(order_id,status,customer_id)
                   VALUES (%s,%s,%s) ON CONFLICT (order_id) DO NOTHING""",
                (order_id, status, customer_id),
            )


def create_demo_order_table(dsn: str | None = None) -> None:
    with connect(dsn) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS demo_orders (
                order_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                customer_id TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)


def migrate(dsn: str | None = None) -> None:
    # Keep the fixture table migration in the same deployment step.
    create_demo_order_table(dsn)
    apply_migration(dsn)


def create_approval_request(case_id: str, order_id: str,
                            required_role: str = "OPS_APPROVER",
                            dsn: str | None = None) -> dict[str, Any]:
    if not case_id.startswith("CASE-") or len(case_id) > 128:
        raise PersistenceError("Invalid case ID")
    if not order_id.strip() or len(order_id) > 128:
        raise PersistenceError("Invalid order ID")
    if required_role != "OPS_APPROVER":
        raise PersistenceError("Unsupported approval role")
    request_id = uuid.uuid4()
    with connect(dsn) as conn:
        conn.execute(
            """INSERT INTO approval_requests(case_id,request_id,order_id,required_role,status)
               VALUES (%s,%s,%s,%s,'PENDING')
               ON CONFLICT (case_id) DO NOTHING""",
            (case_id, request_id, order_id, required_role),
        )
        row = conn.execute(
            "SELECT * FROM approval_requests WHERE case_id=%s", (case_id,)
        ).fetchone()
        if row["order_id"] != order_id or row["required_role"] != required_role:
            raise PersistenceError("Case already has a different approval request")
        return row


def decide_approval(case_id: str, actor_id: str, actor_role: str,
                    decision: str, reason: str,
                    dsn: str | None = None) -> dict[str, Any]:
    roles = DEMO_IDENTITIES.get(actor_id, set())
    if actor_role not in roles or actor_role != "OPS_APPROVER":
        raise PersistenceError("Approver identity/role is not authorized by demo IAM")
    decision = decision.upper()
    if decision not in {"APPROVED", "REJECTED"}:
        raise PersistenceError("Decision must be APPROVED or REJECTED")
    if not reason.strip() or len(reason.strip()) > 2000:
        raise PersistenceError("Decision reason is required (max 2000 chars)")
    with connect(dsn) as conn:
        row = conn.execute(
            "SELECT * FROM approval_requests WHERE case_id=%s FOR UPDATE", (case_id,)
        ).fetchone()
        if row is None:
            raise PersistenceError("Approval request not found")
        prior = conn.execute(
            "SELECT event_json FROM approval_decisions WHERE case_id=%s", (case_id,)
        ).fetchone()
        if prior:
            event = prior["event_json"]
            if event["data"]["actorId"] == actor_id and event["data"]["decision"] == decision and event["data"]["reason"] == reason.strip():
                return event
            raise PersistenceError("Case already has a different decision")
        event_id = uuid.uuid4()
        decided_at = datetime.now(timezone.utc)
        event = {
            "specversion": "1.0", "id": str(event_id),
            "source": "urn:example:enterprise-ops:postgres-approval-service",
            "type": "com.example.enterprise.ops.approval.decision.v1",
            "time": decided_at.isoformat(),
            "data": {"caseId": case_id, "orderId": row["order_id"],
                     "requestId": str(row["request_id"]), "decision": decision,
                     "actorId": actor_id, "actorRole": actor_role,
                     "reason": reason.strip(), "decidedAt": decided_at.isoformat(),
                     "actionExecuted": False}
        }
        conn.execute(
            """INSERT INTO approval_decisions
               (event_id,case_id,decision,actor_id,actor_role,reason,decided_at,event_json)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
            (event_id, case_id, decision, actor_id, actor_role, reason.strip(),
             decided_at, Jsonb(event)),
        )
        conn.execute("UPDATE approval_requests SET status=%s WHERE case_id=%s",
                     (decision, case_id))
        conn.execute(
            "INSERT INTO event_outbox(event_id,topic,message_key,payload) VALUES (%s,%s,%s,%s)",
            (event_id, APPROVAL_TOPIC, case_id, Jsonb(event)),
        )
        return event


def execute_simulated_action(approval_event_id: str, case_id: str, order_id: str,
                             action: str, requested_by: str, idempotency_key: str,
                             dsn: str | None = None) -> dict[str, Any]:
    rule = ACTION_ALLOWLIST.get(action)
    if not rule:
        raise PersistenceError("Action is not allowlisted")
    role, next_status = rule
    if role not in DEMO_IDENTITIES.get(requested_by, set()):
        raise PersistenceError("Requester is not authorized by demo IAM")
    if not idempotency_key or len(idempotency_key) > 200:
        raise PersistenceError("Valid idempotency key is required")
    canonical = json.dumps(
        {"approvalEventId": approval_event_id, "caseId": case_id,
         "orderId": order_id, "action": action, "requestedBy": requested_by},
        sort_keys=True, separators=(",", ":"),
    )
    payload_hash = hashlib.sha256(canonical.encode()).hexdigest()
    with connect(dsn) as conn:
        prior = conn.execute(
            "SELECT payload_hash,result_json FROM action_requests WHERE idempotency_key=%s FOR UPDATE",
            (idempotency_key,),
        ).fetchone()
        if prior:
            if prior["payload_hash"] != payload_hash:
                raise PersistenceError("Idempotency key reused with conflicting payload")
            return prior["result_json"]

        approval = conn.execute(
            """SELECT * FROM approval_decisions
               WHERE event_id=%s AND case_id=%s FOR UPDATE""",
            (approval_event_id, case_id),
        ).fetchone()
        if not approval or approval["decision"] != "APPROVED":
            raise PersistenceError("Matching approved decision is required")
        if approval["actor_role"] != "OPS_APPROVER":
            raise PersistenceError("Approval role is insufficient")
        order = conn.execute(
            "SELECT * FROM demo_orders WHERE order_id=%s FOR UPDATE", (order_id,)
        ).fetchone()
        if not order:
            raise PersistenceError("Order not found in demo fixture store")
        if next_status not in ORDER_TRANSITIONS.get(order["status"], set()):
            raise PersistenceError(f"Invalid state transition {order['status']} -> {next_status}")

        request_id = uuid.uuid4()
        event_id = uuid.uuid4()
        now = datetime.now(timezone.utc)
        result = {
            "specversion": "1.0", "id": str(event_id),
            "type": "com.example.enterprise.ops.action.completed.v1",
            "time": now.isoformat(),
            "data": {"requestId": str(request_id), "caseId": case_id,
                     "approvalEventId": approval_event_id, "orderId": order_id,
                     "action": action, "previousStatus": order["status"],
                     "currentStatus": next_status, "status": "SUCCEEDED",
                     "actionExecuted": True, "executionMode": "SIMULATED_ONLY"}
        }
        conn.execute(
            """INSERT INTO action_requests
               (request_id,idempotency_key,payload_hash,case_id,approval_event_id,
                order_id,action,requested_by,status,result_json)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'SUCCEEDED',%s)""",
            (request_id, idempotency_key, payload_hash, case_id, approval_event_id,
             order_id, action, requested_by, Jsonb(result)),
        )
        conn.execute("UPDATE demo_orders SET status=%s,updated_at=%s WHERE order_id=%s",
                     (next_status, now, order_id))
        conn.execute(
            """INSERT INTO action_audit(request_id,case_id,event_type,actor_id,details_json)
               VALUES (%s,%s,'ACTION_EXECUTED',%s,%s)""",
            (request_id, case_id, requested_by,
             Jsonb({"action": action, "approvalEventId": approval_event_id, "orderId": order_id})),
        )
        conn.execute(
            "INSERT INTO event_outbox(event_id,topic,message_key,payload) VALUES (%s,%s,%s,%s)",
            (event_id, ACTION_RESULT_TOPIC, case_id, Jsonb(result)),
        )
        return result


def claim_outbox(limit: int = 100, dsn: str | None = None) -> list[dict[str, Any]]:
    """Claim a batch using SKIP LOCKED. Caller must mark success or record failure."""
    if not 1 <= limit <= 1000:
        raise PersistenceError("Outbox batch size must be between 1 and 1000")
    with connect(dsn) as conn:
        rows = conn.execute(
            """SELECT event_id,topic,message_key,payload,attempts
               FROM event_outbox WHERE published_at IS NULL
               ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT %s""",
            (limit,),
        ).fetchall()
        return rows


def mark_outbox_published(event_id: str, dsn: str | None = None) -> None:
    with connect(dsn) as conn:
        conn.execute(
            "UPDATE event_outbox SET published_at=now(),attempts=attempts+1,last_error=NULL WHERE event_id=%s AND published_at IS NULL",
            (event_id,),
        )


def mark_outbox_failed(event_id: str, error: str, dsn: str | None = None) -> None:
    with connect(dsn) as conn:
        conn.execute(
            "UPDATE event_outbox SET attempts=attempts+1,last_error=%s WHERE event_id=%s AND published_at IS NULL",
            (error[:2000], event_id),
        )


@contextmanager
def postgres_langgraph_checkpointer(dsn: str | None = None) -> Iterator[Any]:
    """Yield a PostgresSaver after creating its checkpoint tables if needed."""
    target = dsn or DATABASE_URL
    if not target:
        raise PersistenceError("Set DATABASE_URL for the LangGraph PostgreSQL checkpointer")
    from langgraph.checkpoint.postgres import PostgresSaver
    with PostgresSaver.from_conn_string(target) as saver:
        saver.setup()
        yield saver


def get_approval_event_id(case_id: str, dsn: str | None = None) -> str:
    """Return the persisted approval decision event ID for an approved case."""
    with connect(dsn) as conn:
        row = conn.execute(
            """SELECT event_id,decision FROM approval_decisions
               WHERE case_id=%s""",
            (case_id,),
        ).fetchone()
        if row is None:
            raise PersistenceError("No approval decision exists for this case")
        if row["decision"] != "APPROVED":
            raise PersistenceError("The case does not have an approved decision")
        return str(row["event_id"])
