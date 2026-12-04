# Phase 12 — Enterprise Action Execution Gateway

This phase adds a **local-only simulated execution boundary** after the Phase 11 approval workflow.

## What it demonstrates

- A strict allowlist: `reserve_inventory`, `mark_order_ready_for_review`, `create_fulfillment_request`.
- Independent approval, case-correlation, age, actor, role, requestor, and action checks.
- Synthetic order-state transition validation.
- SQLite transaction covering the action record, state transition, append-only audit entry, and transactional outbox record.
- Idempotency keys: identical retries return the original result; conflicting reuse is rejected.
- Compensation as a separately authorized synthetic state transition.
- Result events staged for `enterprise.ops.actions.results`.

## Run

From this directory:

```bash
python -m pip install pytest
python action_gateway.py init
pytest -q
```

Example invocation:

```bash
python action_gateway.py execute \
  --approval-json '{"eventId":"approval-event-001","caseId":"CASE-001","decision":"APPROVED","actorId":"alex.approver","role":"OPS_APPROVER","reason":"Reviewed evidence","issuedAt":"2026-12-04T10:00:00+00:00"}' \
  --request-json '{"caseId":"CASE-001","orderId":"order-demo-001","action":"reserve_inventory","requestedBy":"sam.operator","idempotencyKey":"CASE-001-reserve-v1"}'
```

Use a current timezone-aware `issuedAt` value when running the example.

## Outbox publishing

`publish_outbox()` returns pending records. A Kafka publisher should publish each event to its recorded topic and call `mark_published(event_id)` only after broker acknowledgement. A crash after broker acknowledgement but before marking can cause a duplicate; consumers must deduplicate by `eventId`. This lab intentionally separates publishing from execution so broker delivery is not falsely represented as atomic with SQLite.

## Security and production boundary

- The demo identity directory is hard-coded synthetic data, not authentication. A production gateway must validate signed identity tokens and issuer/audience/expiry, derive roles from trusted IAM, and enforce service and topic ACLs.
- Approval payloads must arrive over an authenticated channel from the Phase 11 approval service. This lab's JSON payload is not cryptographically signed; the caller must not be trusted merely because it supplies `actorId` or `role`.
- Approval freshness is checked against a one-hour demo window. Production needs policy-defined expiry, revocation, separation of duties, and replay protection across services.
- SQLite is for a single-process lab. Production requires a transactional database, concurrency control, secrets management, durable messaging/outbox relay, monitoring, and tested disaster recovery.
- The gateway performs no network calls and does not write to real ERP, inventory, fulfillment, or payment systems.
- Compensation is not a universal rollback. Real workflows need domain-specific compensating commands and reconciliation for irreversible side effects.

## Event flow

```mermaid
flowchart LR
  A[Approval event] --> B[Validate identity and policy]
  B --> C[Check action allowlist]
  C --> D[Check idempotency and order state]
  D --> E[SQLite transaction]
  E --> F[Simulated order transition]
  E --> G[Append-only audit]
  E --> H[Transactional outbox]
  H --> I[enterprise.ops.actions.results]
```
