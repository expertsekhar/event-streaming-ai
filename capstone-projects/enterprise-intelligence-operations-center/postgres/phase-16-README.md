# Phase 16 — End-to-End PostgreSQL-Backed Agentic Runtime

This phase wires the previously separate building blocks into one runnable process design. It keeps event ingestion, approval resume, and action execution as separate commands so that an AI workflow cannot silently perform a high-impact action.

## Architecture

```mermaid
flowchart LR
    A[Kafka intelligence event] --> B[LangGraph supervisor]
    B --> C[Policy RAG + read-only MCP]
    C --> D{Approval required?}
    D -->|Yes| E[PostgreSQL checkpoint]
    E --> F[Pending approval topic]
    F --> G[Human approval service]
    G --> H[PostgreSQL decision + audit + outbox]
    H --> I[Kafka approval topic]
    I --> J[LangGraph resume]
    D -->|No| K[Case event]
    J --> K
    K --> L[Explicit operator action command]
    L --> M[PostgreSQL action gateway]
    M --> N[Action audit + outbox]
    N --> O[Kafka outbox relay]
    O --> P[Downstream inbox dedupe]
```

## Configure

From this directory:

```bash
python -m pip install -r requirements.txt
python -m pip install -r postgres/requirements.txt
export DATABASE_URL='postgresql://user:password@localhost:5432/event_streaming_ai'
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
python -c "from postgres_store import migrate; migrate()"
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f postgres/migrations/002_outbox_relay.sql
```

The LangGraph PostgreSQL checkpointer creates its own tables through `PostgresSaver.setup()` when the runtime starts. Keep a consistent database and graph state schema across the event and approval processes.

## Start the workflow

Terminal 1 — consume intelligence events and invoke LangGraph:

```bash
python agentic_runtime.py consume-events
```

Terminal 2 — consume approval decisions and resume the saved graph:

```bash
python agentic_runtime.py consume-approvals
```

Create the approval request using the case/order IDs in the pending-approval notification, record a decision with the PostgreSQL service CLI, and publish the approval outbox:

```python
python postgres_approval_cli.py request --case-id CASE-event-123 --order-id order-demo-001
python postgres_approval_cli.py decide --case-id CASE-event-123 --actor alex.approver --role OPS_APPROVER --decision APPROVED --reason "Reviewed evidence and policy requirements"
```

Run `python outbox_relay.py` in another terminal to publish committed approval and action outbox events. The approval consumer resumes the graph and emits an updated case. The current approval service function returns the event; the outbox relay publishes it after the transaction commits.

## Explicit action boundary

Approval does not automatically execute an action. After reviewing the resumed case, an authorized operator must explicitly request a simulated action:

```bash
python agentic_runtime.py execute-action \
  --case-id CASE-event-123 \
  --order-id order-demo-001 \
  --action reserve_inventory \
  --requested-by sam.operator \
  --idempotency-key CASE-event-123-reserve-v1
```

The command looks up the durable approval event ID in PostgreSQL, verifies that the matching decision is APPROVED, checks the allowlist, operator role, current synthetic order state, and idempotency key, then writes the action state, audit row, and outbox event in one PostgreSQL transaction. It updates only the `demo_orders` fixture table.

## Operational guarantees and limitations

- Workflow state is persisted by LangGraph's PostgreSQL checkpointer; the SQLite supervisor remains available for the earlier local lab.
- Approval and action state changes are committed with their outbox records in PostgreSQL.
- The outbox relay provides at-least-once Kafka publication. Consumers must deduplicate using the stable event ID.
- Kafka output publication and source offset commit are not atomic in these consumer loops; a crash between them can duplicate output. Use downstream inbox deduplication or Kafka transactions where the entire processing boundary can be contained in Kafka.
- The demo identity map is synthetic. Event role fields are not identity proof. Production must authenticate users/workloads, verify signed claims, re-authorize resource access, and apply Kafka ACLs.
- The policy corpus, MCP fixtures, and action order store remain synthetic. No ERP, CRM, SAP, inventory, payment, or fulfillment API is called.
- The relay's synchronous flush-per-record implementation is a learning baseline. Add lease renewal, bounded asynchronous batches, health/metrics, dead-letter replay, and alerting before production.
- Integration with PostgreSQL, Kafka, MCP, and LangGraph has not been executed in this repository environment. Run the tests and a disposable infrastructure exercise before claiming runtime validation.


## Operational visibility (Phase 17)

The [Phase 17 observability guide](../../../../kubernetes/agentic-platform/observability/README.md) adds traces, application metrics, dashboards, alerts, and controlled failure-injection exercises around this integrated workflow. Install `../observability-requirements.txt` from the capstone directory before starting the runtime. See the failure-injection guide for isolated malformed-event, dependency-outage, and replay scenarios.
