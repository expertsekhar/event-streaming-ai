"""CLI for the PostgreSQL-backed approval service used by Phase 16."""
from __future__ import annotations

import argparse
import json

from postgres_store import create_approval_request, decide_approval, connect


def main() -> None:
    parser = argparse.ArgumentParser(description="PostgreSQL human approval service")
    commands = parser.add_subparsers(dest="command", required=True)
    request = commands.add_parser("request")
    request.add_argument("--case-id", required=True)
    request.add_argument("--order-id", required=True)
    request.add_argument("--role", default="OPS_APPROVER")
    decide = commands.add_parser("decide")
    decide.add_argument("--case-id", required=True)
    decide.add_argument("--actor", required=True)
    decide.add_argument("--role", default="OPS_APPROVER")
    decide.add_argument("--decision", choices=["APPROVED", "REJECTED"], required=True)
    decide.add_argument("--reason", required=True)
    status = commands.add_parser("status")
    status.add_argument("--case-id", required=True)
    args = parser.parse_args()

    if args.command == "request":
        result = create_approval_request(args.case_id, args.order_id, args.role)
    elif args.command == "decide":
        result = decide_approval(args.case_id, args.actor, args.role, args.decision, args.reason)
    else:
        with connect() as db:
            result = db.execute(
                """SELECT r.case_id,r.order_id,r.required_role,r.status,r.requested_at,
                          d.event_id,d.actor_id,d.actor_role,d.decision,d.reason,d.decided_at
                   FROM approval_requests r LEFT JOIN approval_decisions d USING(case_id)
                   WHERE r.case_id=%s""",
                (args.case_id,),
            ).fetchone()
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
