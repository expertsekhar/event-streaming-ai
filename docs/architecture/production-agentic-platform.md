# Production Architecture: Event-Driven Agentic Enterprise Platform

## 1. Logical architecture

The platform is divided into trust zones. Event ingestion and stream processing are separate from AI reasoning; approval is separate from action execution; every boundary has an identity, policy, and audit contract.

```mermaid
flowchart TB
  subgraph Producers[Enterprise systems]
    ERP[ERP / CRM / MES]
    CDC[CDC connectors]
    EDGE[IoT and edge gateways]
  end
  ERP --> BUS
  CDC --> BUS
  EDGE --> BUS
  BUS[(Managed Kafka)]
  BUS --> STREAM[Stream processing]
  STREAM --> LAKE[Lakehouse / analytical store]
  BUS --> ORCH[Agent orchestration]
  ORCH --> RETR[Authorized retrieval services]
  ORCH --> TOOLS[Read-only MCP tool adapters]
  ORCH --> REVIEW[Human approval service]
  REVIEW -->|signed decision event| GATE[Action execution gateway]
  GATE -->|authorized command| SYS[Domain system adapter]
  SYS --> BUS
  ORCH --> TEL[Telemetry / audit]
  REVIEW --> TEL
  GATE --> TEL
```

## 2. Workload boundaries

| Workload | Responsibility | Must not do |
|---|---|---|
| Event gateway | Validate event envelope, authenticate producers, enforce quotas | Make business decisions |
| Stream processors | Stateful enrichment, windows, routing, anomaly signals | Bypass schema or tenant controls |
| Agent supervisor | Coordinate bounded reasoning and read-only tools | Directly mutate enterprise records |
| Retrieval service | Enforce document/tenant ACLs and return cited evidence | Treat retrieved text as instructions |
| Approval service | Record human decision and immutable audit evidence | Execute approved action |
| Action gateway | Re-check identity, approval, policy, state, and idempotency | Trust model output or caller-supplied role claims |
| Domain adapter | Apply narrowly scoped domain command | Accept uncorrelated or unapproved requests |
| Telemetry platform | Correlate traces, metrics, logs, and audit IDs | Leak secrets or unrestricted payload/PII |

## 3. Persistence and delivery

- Kafka is the durable event backbone. Use replication, suitable ISR, TLS, authentication, ACLs, quotas, retention, and tested disaster recovery.
- Use PostgreSQL for durable LangGraph checkpoints, approval state, action requests, and outbox/inbox records. Use managed HA, encrypted storage, connection pooling, backups, point-in-time recovery, and schema migrations.
- Keep workflow checkpoint state separate from business records. A checkpoint is not an authorization grant.
- Use transactional outbox for database-to-Kafka publication and consumer inbox/deduplication for replay-safe processing.
- Treat cross-system operations as sagas. Define compensating actions and reconciliation; compensation is not a guaranteed rollback.
- Use a schema registry and compatibility policy for every externally consumed event contract.

Kafka transactions can provide atomicity for Kafka input/output within supported transactional processing patterns. They do not automatically create one atomic transaction spanning PostgreSQL, a model provider, and an ERP system.

## 4. Security and authorization

1. Authenticate workloads with platform workload identity or mTLS; authenticate users through the enterprise identity provider.
2. Derive actor, tenant, and roles from verified identity claims. Never authorize based on JSON fields supplied by a model or untrusted caller.
3. Enforce resource-level policy at retrieval and action boundaries; use least-privilege credentials and separate service identities.
4. Verify approval provenance, case/action correlation, expiry, revocation, separation of duties, and policy version at execution time.
5. Use secrets manager integration, key rotation, TLS, encryption at rest, image signing, SBOMs, vulnerability scanning, admission policies, and restricted pod security.
6. Treat prompts, retrieved documents, tool outputs, event payloads, and model responses as untrusted input. Validate structured output and constrain tools by schema and allowlist.
7. Minimize personal data in events and traces. Redact tokens, credentials, and sensitive fields; apply retention and deletion requirements.
8. Keep audit evidence in a separately protected store with monitored access and immutable archival where required.

## 5. Reliability and scaling

- Scale consumers by partition count and measured lag; extra pods beyond partitions do not increase active partition parallelism.
- Use bounded concurrency, backpressure, timeouts, circuit breakers, exponential backoff with jitter, retry budgets, and poison-event quarantine.
- Define idempotency keys from stable business identifiers plus operation/version. Detect conflicting payload reuse.
- Use readiness probes for dependency readiness, liveness probes for process health, and startup probes for slow initialization.
- Set resource requests/limits, disruption budgets, topology spread, autoscaling, graceful shutdown, and offset-drain behavior.
- Test broker outage, database failover, checkpoint restore, model timeout, duplicate approval, stale approval, schema incompatibility, and partial publish/commit failures.
- Define SLOs and alert on lag, processing latency, checkpoint failures, approval queue age, action denials, DLQ growth, and outbox age.

## 6. Observability

Propagate these identifiers across every event, workflow, approval, and action result:

- `eventId`, `correlationId`, `causationId`
- `workflowRunId`, `caseId`, `approvalEventId`, `actionRequestId`
- `tenantId` (where applicable), `schemaVersion`, `policyVersion`

Capture event throughput, consumer lag, processing latency, retries, DLQ count, retrieval latency, tool calls, model latency/cost, approval wait time, checkpoint duration/failure, action outcomes, authorization denials, and outbox age. Avoid high-cardinality labels containing raw customer/order IDs.

## 7. Release and operations gates

- Unit, contract, integration, security, load, chaos, and disaster-recovery tests pass.
- Event schemas are compatible according to documented policy.
- Threat model, data-flow inventory, privacy review where applicable, and model risk review are complete.
- Approval and action policy have named owners and versioned test cases.
- Restore tests prove checkpoint and business-state recovery; runbooks cover replay and reconciliation.
- Dashboards, alerts, SLOs, on-call ownership, rollback, and incident communications are ready.
- No secrets or production data appear in source, logs, sample fixtures, or build artifacts.

## 8. Implementation status

The repository's local phases demonstrate Kafka, stream processing, CDC, lakehouse, AI orchestration, policy retrieval, MCP, approval, and simulated action execution. This architecture document and Kubernetes manifests are deployment guidance, not a deployed or load-tested platform. The current action gateway and approval examples use SQLite and synthetic identity fixtures; production requires the PostgreSQL and identity integrations described above.
