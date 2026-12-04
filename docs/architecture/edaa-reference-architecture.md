# Event-Driven Agentic Architecture (EDAA)

## Purpose

This document describes the book's proposed **Event-Driven Agentic Architecture (EDAA)** framework. EDAA is a design framework introduced by the book, not an established industry standard.

The central idea is to connect enterprise event streams to bounded AI-agent workflows while preserving the reliability, governance, and auditability expected of operational systems.

## Logical flow

```mermaid
flowchart LR
    A[Operational systems] --> B[Event producers]
    B --> C[Event broker]
    C --> D[Stream processing]
    D --> E[Context and retrieval]
    E --> F[Policy-controlled agent]
    F --> G{Approval required?}
    G -->|Yes| H[Human or policy approval]
    G -->|No| I[Authorized action]
    H --> I
    I --> J[Action service]
    J --> K[Result event]
    K --> C
    D --> L[Lakehouse and analytics]
    F --> M[Audit, traces and metrics]
    H --> M
    J --> M
```

## Responsibilities

- **Operational systems:** remain systems of record for business transactions.
- **Event producers:** publish domain events using stable event contracts.
- **Event broker:** provides durable transport, partitioning, retention, and consumer isolation.
- **Stream processing:** enriches, filters, aggregates, and detects patterns.
- **Context and retrieval:** obtains only the documents and records the workflow is authorized to access.
- **Policy-controlled agent:** reasons within a bounded task, tool allow-list, token/time budget, and policy envelope.
- **Approval:** introduces human or policy approval for sensitive, irreversible, or high-impact actions.
- **Action service:** validates authorization and performs the business operation using idempotency controls.
- **Result event:** records the outcome for downstream consumers and audit.
- **Observability:** correlates events, agent runs, approvals, and actions.

## Key design controls

1. Treat event payloads and retrieved content as untrusted input.
2. Propagate correlation and causation identifiers across asynchronous boundaries.
3. Use idempotency keys for side-effecting operations.
4. Separate agent recommendations from action execution.
5. Enforce authorization in the action service, not only in the prompt or agent.
6. Set bounded retries, timeouts, concurrency, and dead-letter handling.
7. Record model, prompt/template, tool, policy, and data-version metadata where appropriate.
8. Define retention, privacy, and deletion behavior for event and prompt data.
9. Make replay behavior explicit; replaying an event must not unintentionally repeat an external side effect.
10. Measure end-to-end latency, queue lag, failures, approval wait time, and action outcomes.

## Example: delayed shipment

1. A logistics platform emits `ShipmentDelayed`.
2. A stream processor enriches it with route and order context.
3. A bounded agent retrieves approved policy and customer context.
4. The agent proposes options, such as notifying the customer or requesting a revised ETA.
5. A policy engine checks action limits; a human approves when required.
6. An action service executes the approved operation idempotently.
7. `CustomerNotificationSent` or `ApprovalRejected` is published as a new event.

## Important distinction

An AI agent is not a transaction coordinator or a substitute for deterministic business controls. Keep financial posting, access control, inventory commitment, and other critical state changes inside validated services and workflows.
