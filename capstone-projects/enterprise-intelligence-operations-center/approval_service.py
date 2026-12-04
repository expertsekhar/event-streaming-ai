"""SQLite-backed human approval and append-only audit demonstration.

The local identity map is synthetic. This service records decisions only; it never
executes order, payment, fulfilment, or other enterprise actions.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

CASE_RE = re.compile(r"^CASE-[A-Za-z0-9._:-]{1,120}$")
ACTOR_RE = re.compile(r"^[A-Za-z0-9._@-]{3,128}$")
ALLOWED_ROLES = {"OPS_APPROVER", "RISK_APPROVER", "OPS_ADMIN"}

# Synthetic teaching identities only. Replace with authenticated enterprise IAM.
DEMO_IDENTITIES = {
    "alex.approver": {"OPS_APPROVER"},
    "riley.risk": {"RISK_APPROVER"},
    "sam.admin": {"OPS_ADMIN", "OPS_APPROVER", "RISK_APPROVER"},
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class ApprovalError(ValueError):
    pass


class ApprovalService:
    def __init__(self, db_path: str | Path = "data/approval-audit.sqlite3"):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self):
        conn = sqlite3.connect(self.db_path, timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        return conn

    def _initialize(self):
        with self._connect() as db:
            db.executescript("""
            CREATE TABLE IF NOT EXISTS approval_requests (
                case_id TEXT PRIMARY KEY,
                request_id TEXT NOT NULL UNIQUE,
                order_id TEXT NOT NULL,
                required_role TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('PENDING','APPROVED','REJECTED')),
                requested_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS approval_audit (
                audit_id TEXT PRIMARY KEY,
                case_id TEXT NOT NULL UNIQUE REFERENCES approval_requests(case_id),
                decision TEXT NOT NULL CHECK(decision IN ('APPROVED','REJECTED')),
                actor_id TEXT NOT NULL,
                actor_role TEXT NOT NULL,
                reason TEXT NOT NULL,
                decided_at TEXT NOT NULL,
                event_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS approval_outbox (
                event_id TEXT PRIMARY KEY,
                case_id TEXT NOT NULL UNIQUE,
                topic TEXT NOT NULL,
                event_json TEXT NOT NULL,
                published_at TEXT
            );
            CREATE TRIGGER IF NOT EXISTS approval_audit_no_update
            BEFORE UPDATE ON approval_audit BEGIN
                SELECT RAISE(ABORT, 'approval audit is append-only');
            END;
            CREATE TRIGGER IF NOT EXISTS approval_audit_no_delete
            BEFORE DELETE ON approval_audit BEGIN
                SELECT RAISE(ABORT, 'approval audit is append-only');
            END;
            """)

    def create_request(self, case_id: str, order_id: str, required_role: str = "OPS_APPROVER") -> dict[str, Any]:
        if not CASE_RE.fullmatch(case_id):
            raise ApprovalError("invalid case_id")
        if not isinstance(order_id, str) or not order_id.strip() or len(order_id) > 128:
            raise ApprovalError("invalid order_id")
        if required_role not in ALLOWED_ROLES:
            raise ApprovalError("unsupported required role")
        now = utc_now()
        request_id = "APR-" + uuid.uuid5(uuid.NAMESPACE_URL, case_id).hex
        with self._connect() as db:
            db.execute(
                """INSERT OR IGNORE INTO approval_requests
                   (case_id,request_id,order_id,required_role,status,requested_at)
                   VALUES (?,?,?,?, 'PENDING',?)""",
                (case_id, request_id, order_id, required_role, now),
            )
            row = db.execute("SELECT * FROM approval_requests WHERE case_id=?", (case_id,)).fetchone()
            if row["order_id"] != order_id or row["required_role"] != required_role:
                raise ApprovalError("case already has a different approval request")
            return dict(row)

    def decide(self, case_id: str, actor_id: str, decision: str, reason: str) -> dict[str, Any]:
        if not CASE_RE.fullmatch(case_id):
            raise ApprovalError("invalid case_id")
        if not isinstance(actor_id, str) or not ACTOR_RE.fullmatch(actor_id):
            raise ApprovalError("invalid actor_id")
        decision = decision.upper() if isinstance(decision, str) else ""
        if decision not in {"APPROVED", "REJECTED"}:
            raise ApprovalError("decision must be APPROVED or REJECTED")
        if not isinstance(reason, str) or not reason.strip() or len(reason.strip()) > 2000:
            raise ApprovalError("a reason of 1-2000 characters is required")

        roles = DEMO_IDENTITIES.get(actor_id, set())
        if not roles:
            raise ApprovalError("unknown demo identity")
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            request = db.execute(
                "SELECT * FROM approval_requests WHERE case_id=?", (case_id,)
            ).fetchone()
            if request is None:
                raise ApprovalError("approval request not found")
            if request["required_role"] not in roles:
                raise ApprovalError("actor is not authorized for this approval")
            existing = db.execute(
                "SELECT * FROM approval_audit WHERE case_id=?", (case_id,)
            ).fetchone()
            if existing:
                if (existing["actor_id"] == actor_id
                    and existing["decision"] == decision
                    and existing["reason"] == reason.strip()):
                    return json.loads(existing["event_json"])
                raise ApprovalError("case already has a recorded decision")

            decided_at = utc_now()
            event_id = "approval-" + uuid.uuid5(
                uuid.NAMESPACE_URL, f"{case_id}:{actor_id}:{decision}"
            ).hex
            event = {
                "specversion": "1.0",
                "id": event_id,
                "source": "urn:example:enterprise-ops:approval-service",
                "type": "com.example.enterprise.ops.approval.decision.v1",
                "time": decided_at,
                "data": {
                    "caseId": case_id,
                    "orderId": request["order_id"],
                    "requestId": request["request_id"],
                    "decision": decision,
                    "actorId": actor_id,
                    "actorRole": request["required_role"],
                    "reason": reason.strip(),
                    "decidedAt": decided_at,
                    "actionExecuted": False
                }
            }
            db.execute(
                """INSERT INTO approval_audit
                   (audit_id,case_id,decision,actor_id,actor_role,reason,decided_at,event_json)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (event_id, case_id, decision, actor_id, request["required_role"],
                 reason.strip(), decided_at, json.dumps(event, separators=(",", ":"))),
            )
            db.execute(
                "UPDATE approval_requests SET status=? WHERE case_id=?",
                (decision, case_id),
            )
            db.execute(
                """INSERT INTO approval_outbox(event_id,case_id,topic,event_json)
                   VALUES (?,?,?,?)""",
                (event_id, case_id, "enterprise.ops.approvals",
                 json.dumps(event, separators=(",", ":"))),
            )
            return event

    def pending_outbox(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM approval_outbox WHERE published_at IS NULL ORDER BY rowid LIMIT ?",
                (max(1, min(limit, 1000)),),
            ).fetchall()
            return [dict(row) for row in rows]

    def mark_published(self, event_id: str):
        with self._connect() as db:
            db.execute(
                "UPDATE approval_outbox SET published_at=? WHERE event_id=? AND published_at IS NULL",
                (utc_now(), event_id),
            )

    def get_status(self, case_id: str) -> dict[str, Any] | None:
        with self._connect() as db:
            row = db.execute(
                """SELECT r.case_id,r.order_id,r.required_role,r.status,r.requested_at,
                          a.actor_id,a.decision,a.reason,a.decided_at
                   FROM approval_requests r LEFT JOIN approval_audit a USING(case_id)
                   WHERE r.case_id=?""", (case_id,)
            ).fetchone()
            return dict(row) if row else None


def publish_outbox(service: ApprovalService, brokers: str) -> int:
    """Publish committed outbox records; downstream consumers deduplicate by event id."""
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": brokers, "enable.idempotence": True, "acks": "all"})
    published = 0
    for row in service.pending_outbox():
        delivery = {"ok": False, "error": None}

        def callback(error, _message):
            delivery["ok"] = error is None
            delivery["error"] = str(error) if error else None

        producer.produce(
            row["topic"], key=row["case_id"].encode(),
            value=row["event_json"].encode(), on_delivery=callback
        )
        producer.flush(10)
        if not delivery["ok"]:
            raise RuntimeError(f"approval event publish failed: {delivery['error']}")
        service.mark_published(row["event_id"])
        published += 1
    return published


def main():
    parser = argparse.ArgumentParser(description="Local approval audit demonstration")
    sub = parser.add_subparsers(dest="command", required=True)
    req = sub.add_parser("request")
    req.add_argument("--case-id", required=True)
    req.add_argument("--order-id", required=True)
    req.add_argument("--role", default="OPS_APPROVER")
    dec = sub.add_parser("decide")
    dec.add_argument("--case-id", required=True)
    dec.add_argument("--actor", required=True)
    dec.add_argument("--decision", choices=["APPROVED", "REJECTED"], required=True)
    dec.add_argument("--reason", required=True)
    status = sub.add_parser("status")
    status.add_argument("--case-id", required=True)
    pub = sub.add_parser("publish-outbox")
    args = parser.parse_args()
    service = ApprovalService(os.getenv("APPROVAL_DB", "data/approval-audit.sqlite3"))
    if args.command == "request":
        result = service.create_request(args.case_id, args.order_id, args.role)
    elif args.command == "decide":
        result = service.decide(args.case_id, args.actor, args.decision, args.reason)
    elif args.command == "status":
        result = service.get_status(args.case_id)
    else:
        result = {"published": publish_outbox(service, os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))}
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
