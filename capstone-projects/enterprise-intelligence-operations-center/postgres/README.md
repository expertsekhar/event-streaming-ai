# Phase 14 — PostgreSQL Persistence

This phase adds PostgreSQL-backed primitives alongside, not in place of, the SQLite learning examples.

## Components
- `migrations/001_initial.sql`: approval, decision, action, audit, and outbox schema.
- `../postgres_store.py`: transactional approval and simulated action APIs, idempotency, row locking, outbox claim helpers, and a LangGraph PostgreSQL checkpointer context manager.
- `../test_postgres_store.py`: opt-in integration tests against a disposable PostgreSQL database.

## Setup

Requires Python 3.11+, PostgreSQL 14+ (recommended), and a disposable test database.

```bash
python -m pip install "psycopg[binary]>=3.2,<4" "langgraph-checkpoint-postgres>=2.0,<4" pytest
export DATABASE_URL='postgresql://user:password@localhost:5432/event_streaming_ai'
python -c "from postgres_store import migrate; migrate()"
```

Run from this capstone directory so the local module imports resolve.

## Example

```python
from postgres_store import (
    migrate, create_approval_request, decide_approval,
    execute_simulated_action, claim_outbox
)

migrate()
create_approval_request("CASE-demo-001", "order-demo-001")
event = decide_approval(
    "CASE-demo-001", "alex.approver", "OPS_APPROVER",
    "APPROVED", "Reviewed evidence and policy requirements"
)
result = execute_simulated_action(
    event["id"], "CASE-demo-001", "order-demo-001",
    "reserve_inventory", "sam.operator", "CASE-demo-001-reserve-v1"
)
print(result)
print(claim_outbox())
```

## LangGraph checkpointer

`postgres_langgraph_checkpointer()` yields a configured `PostgresSaver`. Compile the graph with the yielded saver and retain stable `thread_id` values for each case. For example:

```python
from postgres_store import postgres_langgraph_checkpointer
from langgraph_ops import build_graph

with postgres_langgraph_checkpointer() as checkpointer:
    graph = build_graph(checkpointer=checkpointer)
    # Invoke graph with config={"configurable": {"thread_id": "CASE-..."}}
```

Keep the existing SQLite checkpointer for local labs. A production rollout must migrate and validate checkpoint data deliberately; do not point a PostgreSQL saver at the SQLite database.

## Outbox relay semantics

The outbox rows are committed in the same PostgreSQL transaction as approval/action state. A relay should claim rows with `FOR UPDATE SKIP LOCKED`, publish to Kafka with acknowledgements, and mark the row published only after broker acknowledgement. If the process crashes after Kafka accepts the event but before PostgreSQL records publication, it may publish again. Consumers must deduplicate by event ID. The sample `claim_outbox` helper returns rows within a short transaction; for a multi-worker production relay, implement a lease/claim column or keep the row lock open only while claiming and mark a lease atomically. Do not hold database locks during network publishing.

## Security and correctness boundaries

- The demo identity map is synthetic and is not authentication. Production must validate signed identity/workload claims and derive roles from trusted IAM.
- The approval event ID is matched against the database decision record; callers cannot authorize by sending an arbitrary JSON approval.
- The action API is simulated-only and updates only the `demo_orders` fixture table. It does not call ERP, inventory, payment, or fulfillment systems.
- The schema's audit trigger prevents update/delete through ordinary application SQL roles; production should additionally restrict table ownership, privileges, and DDL access, and export immutable audit evidence.
- Approval freshness/revocation, tenant policy, policy version, and signature provenance must be enforced by a production identity/policy service before execution.
- The migration creates relational tables; LangGraph's `PostgresSaver.setup()` creates its own checkpoint tables. Keep the two migration lifecycles coordinated.
- PostgreSQL integration tests are skipped unless `TEST_POSTGRES_DSN` is set to a disposable database. They have not been run in this repository environment.


## Phase 25 migration ordering

The unified Compose lab applies `migrations/000_demo_orders.sql` first to create and seed the synthetic action-gateway fixture, then applies migrations 001–003. The LangGraph `PostgresSaver.setup()` lifecycle remains initialized by the runtime. Never apply the demo fixture migration to a production business schema.
