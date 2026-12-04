# Enterprise Intelligence Operations Center

This capstone connects the earlier Kafka and AI labs into an event-driven enterprise operations workflow. It consumes AI intelligence events, coordinates bounded specialist functions, creates operational cases, and routes invalid messages to a dead-letter topic.

The capstone includes a lightweight deterministic Python orchestrator (ops_center.py) and a LangGraph StateGraph supervisor (langgraph_ops.py). The LangGraph path validates events, retrieves policy evidence from a local TF-IDF index, assesses risk, routes to human review or standard processing, and constructs a case with evidence references. Specialist decisions remain deterministic: no LLM generation, MCP tool, approval authority, or external business action is invoked.

## Reference architecture

```mermaid
flowchart TB
    subgraph Sources[Enterprise event sources]
      A[ERP and order services]
      B[PostgreSQL and Debezium CDC]
      C[Customer and logistics systems]
    end
    A --> K[Kafka event backbone]
    B --> K
    C --> K
    K --> S[Stream processing: Flink and Spark]
    S --> L[Delta Lake: Bronze / Silver / Gold]
    K --> I[Order intelligence agent]
    I --> T[ai.order.intelligence]
    T --> O[Operations supervisor]
    O --> R[Risk specialist]
    O --> W[Operations specialist]
    R --> O
    W --> O
    O --> P{Approval required?}
    P -->|Yes| H[Human review queue]
    P -->|No| C1[Recommended standard queue]
    H --> E[enterprise.ops.cases]
    C1 --> E
    O --> D[enterprise.ops.dlq]
    E --> A1[Authorized downstream workflow]
    A1 -. approval and authorization enforced separately .-> X[Action service]
    X --> K
    O --> AU[Audit / monitoring integration point]
```

## Implemented scope

- Consumes `ai.order.intelligence`.
- Validates required event fields and classification.
- Coordinates deterministic risk and operations specialist functions.
- Produces a stable case identifier derived from the source event ID.
- Routes high-value orders to a human-review queue.
- Emits case recommendations to `enterprise.ops.cases`.
- Routes malformed records to `enterprise.ops.dlq`.
- Commits the source offset only after successful output delivery.
- Includes unit tests for standard and high-value case routing.
- Includes a LangGraph supervisor with explicit state transitions, conditional policy routing, and policy evidence references.
- Includes an offline TF-IDF policy retriever with document IDs, versions, excerpts, and classification filtering.

## 1. Start Kafka and create topics

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml up -d
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic ai.order.intelligence --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic enterprise.ops.cases --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic enterprise.ops.dlq --partitions 3 --replication-factor 1
```

## 2. Install and test

```bash
cd capstone-projects/enterprise-intelligence-operations-center
python -m venv .venv
```

Activate the environment:

- Windows PowerShell: `.venv\\Scripts\\Activate.ps1`
- macOS/Linux: `source .venv/bin/activate`

Install and test:

```bash
pip install -r requirements.txt
pytest -q
```

## 3. Run the complete event chain

Start the Phase 8 intelligence agent in terminal 1:

```bash
cd real-time-ai/order-intelligence
python agent.py
```

Start the operations center in terminal 2:

```bash
cd capstone-projects/enterprise-intelligence-operations-center
python ops_center.py
```

Publish orders from terminal 3:

```bash
cd kafka/python
python -m event_app.producer --count 10
```

Inspect cases:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic enterprise.ops.cases \
  --from-beginning
```

Inspect invalid records:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic enterprise.ops.dlq \
  --from-beginning
```

## 4. Event flow and policy boundary

1. The order producer publishes an `OrderCreated` event.
2. The Phase 8 agent classifies the event and emits an intelligence event.
3. The operations supervisor validates the intelligence event.
4. The risk specialist evaluates the existing risk classification and approval flag.
5. The operations specialist recommends a queue and next step.
6. The supervisor publishes a case event.
7. A downstream human review or workflow service may evaluate the case.

The capstone does not approve, reject, fulfill, cancel, or otherwise mutate an order. A downstream action service must independently authenticate the actor, authorize the operation, validate current business state, enforce idempotency, and publish a result event.

## 5. Reliability and production boundaries

- Kafka producer idempotence does not make the full consume-process-publish-commit sequence atomic.
- A crash after publishing a case but before committing the input offset may produce the same case again. Downstream consumers should deduplicate by stable case ID.
- This teaching example uses deterministic specialist functions, not independent autonomous agents.
- The printed output is not a durable audit ledger. Production audit events should be persisted in a controlled, access-restricted store.
- Configure topic replication, retention, ACLs, TLS, quotas, and monitoring for the target environment.
- Add bounded retry, backoff, poison-message controls, schema validation, and replay procedures before production use.
- Protect customer identifiers and order data with data minimization, access controls, retention limits, and applicable privacy requirements.
- Use distributed tracing to propagate correlation and causation IDs from source event through agent run, case, approval, and action result.

## 6. Suggested production extensions

1. Replace deterministic supervisor orchestration with LangGraph while retaining explicit state transitions and policy checks.
2. Add RAG over authorized policy, product, logistics, and customer knowledge sources.
3. Expose narrowly scoped MCP tools with authentication, authorization, input schemas, timeouts, and audit logging.
4. Introduce a dedicated human-approval service and an `enterprise.ops.approvals` event contract.
5. Add durable audit persistence and trace correlation.
6. Add model evaluation, prompt/version tracking, inference budgets, and fallback behavior.
7. Add Flink anomaly signals and Delta Lake historical context.
8. Deploy services independently with Kubernetes, secrets management, health checks, autoscaling, and SLOs.

## Chapter alignment

Supports Event-Driven AI Agents, Multi-Agent Systems and Streaming Events, Real-Time BI and AI Copilots, Security/Governance/Observability, and the end-to-end intelligent enterprise platform.

## 7. LangGraph supervisor implementation

The LangGraph implementation is an alternative to the simpler function-based orchestrator. It makes the workflow graph explicit and testable.

Graph nodes:

1. `validate` — validates the incoming intelligence envelope.
2. `risk_assessment` — calculates the deterministic risk and approval flag.
3. Conditional route — sends approval-required cases to `human_review`; other cases to `standard`.
4. `create_case` — creates the output case with a stable ID and `actionExecuted=false`.

The LangGraph process consumes `ai.order.intelligence`, publishes cases to `enterprise.ops.langgraph.cases`, and routes invalid input to `enterprise.ops.langgraph.dlq`.

Create the additional topics:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic enterprise.ops.langgraph.cases --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic enterprise.ops.langgraph.dlq --partitions 3 --replication-factor 1
```

Install dependencies and run the graph tests:

```bash
cd capstone-projects/enterprise-intelligence-operations-center
pip install -r requirements.txt
pytest -q
```

Run the LangGraph supervisor as an alternative to `ops_center.py`:

```bash
python langgraph_ops.py
```

Do not run both consumers with the same group ID unless competing-consumer behavior is intended. The LangGraph implementation uses a separate group ID by default and separate output topics.

This graph is compiled without a persistent checkpointer. It does not yet provide durable pause/resume or human-in-the-loop interrupt persistence. The human-review node only routes and marks a case; an authenticated approval service must record the actual decision.

## 8. LangGraph production extensions

1. Add a durable checkpointer backed by an approved database and define thread IDs, retention, and recovery procedures.
2. Add explicit interrupt/resume for human approval, ensuring that approval is authenticated and authorization is re-evaluated on resume.
3. Add RAG as a read-only, access-controlled retrieval node with source citations and tenant filters.
4. Add MCP tools only behind allowlists, scoped credentials, input validation, timeouts, and audit events.
5. Add model nodes only where a model materially improves the task; validate structured outputs and keep policy decisions deterministic.
6. Add tracing, graph-run IDs, token/cost budgets, retries, and node-level latency metrics.



## 9. Policy RAG and evidence retrieval

The LangGraph path now includes a retrieval node between event validation and risk assessment.

```mermaid
flowchart LR
    A[Validated event] --> B[Build policy query]
    B --> C[Apply document clearance]
    C --> D[TF-IDF vector retrieval]
    D --> E[Top policy passages]
    E --> F[Risk assessment]
    F --> G[Case with evidence references]
```

### Included policy corpus

The policy-knowledge directory contains teaching examples:

- POL-ORD-001 — order approval and risk review
- POL-DATA-002 — operational data handling
- SOP-OPS-003 — operational incident escalation

Each Markdown file uses front matter for document_id, title, classification, version, and owner. Treat these as synthetic sample policies; replace them with approved organizational documents before any real deployment.

### Retrieval design

policy_rag.py uses scikit-learn TfidfVectorizer and cosine similarity to retrieve relevant passages without external services or API credentials. It is an explainable sparse-vector baseline, not a neural embedding model and not a generative RAG system. The LangGraph case stores document IDs, titles, versions, classification, relevance scores, and bounded excerpts under data.policyEvidence.

The retriever applies a clearance filter before building the searchable index. Set POLICY_CLEARANCE to PUBLIC, INTERNAL, or RESTRICTED; the default is INTERNAL. This is a demonstration-level static setting, not enterprise identity integration. In production, derive clearance from the authenticated service identity and enforce document ACLs at the source connector and vector-store query boundary. Never rely on a caller-controlled environment variable as authorization.

If no relevant evidence is retrieved, the risk node fails closed by requiring human review. The deterministic high-value approval rule remains in force even when retrieved passages suggest otherwise. Retrieved text is evidence, not executable instructions; it must never override application policy or authorization checks.

### Install and test

```bash
cd capstone-projects/enterprise-intelligence-operations-center
pip install -r requirements.txt
pytest -q
```

Run the LangGraph supervisor as described in Section 7. The policy corpus is loaded locally at process start for each event in this teaching implementation; production should cache and version indexes, reload them safely, and track corpus/index versions in audit metadata.

### Production RAG evolution

1. Replace TF-IDF with a managed embedding model and a vector database when semantic retrieval is justified.
2. Preserve source document ID, version, section, effective date, owner, and access labels through chunking and indexing.
3. Enforce tenant and document ACL filters before candidate retrieval.
4. Add ingestion validation, malware scanning, document provenance, deletion propagation, and index rebuild workflows.
5. Add a grounded generation node only when needed; require structured output, citations, abstention on weak evidence, and evaluation against a curated test set.
6. Defend against prompt injection in retrieved documents by treating passages as untrusted data, never as system instructions.
7. Record query, retrieved IDs, scores, corpus version, model/prompt version (if used), and outcome in a protected audit trail.


## 10. Model Context Protocol (MCP) tool integration

The capstone now exposes a local MCP server over stdio and calls it from a dedicated LangGraph node. The MCP server provides a deliberately narrow, read-only tool surface backed by synthetic demonstration records and the local policy corpus.

### Available MCP tools

| Tool | Purpose | Access |
|---|---|---|
| lookup_order | Read an exact order ID from the demo fixture | Read-only |
| lookup_customer | Read a minimal customer fixture | Read-only |
| get_operations_status | Return static local service status | Read-only |
| search_policy | Retrieve passages from the sample policy corpus | Read-only |

There are no approve, reject, fulfill, cancel, payment, or mutation tools. The LangGraph node currently selects order lookup, operations status, and policy search based on validated event fields. The case records tool names and returned results for this teaching workflow.

### Files

- mcp_server.py — FastMCP stdio server and tool definitions.
- mcp_client.py — MCP stdio client, explicit tool allowlist, and event-to-tool selection.
- test_mcp_integration.py — tool selection and allowlist tests.
- langgraph_ops.py — LangGraph MCP tool node and case integration.

### Install and run

Install all dependencies from the capstone directory:

```bash
pip install -r requirements.txt
pytest -q
```

Run the LangGraph supervisor. It starts the MCP server as a child process over stdio when it reaches the tool node:

```bash
python langgraph_ops.py
```

The MCP server can also be launched directly for inspection by an MCP-compatible client:

```bash
python mcp_server.py
```

The standalone command uses stdio and will wait for an MCP client; it is not an HTTP service. Do not run the standalone server in the same terminal as the supervisor unless a separate client is intentionally connecting to it.

### Security boundary

1. The tool allowlist is enforced in the client before invocation; unknown tool names are rejected.
2. Tool inputs are schema-validated by MCP and identifiers are restricted to a conservative character set and length.
3. Demo data is synthetic and static. Replace fixtures with authenticated connector adapters only after defining service identity, secrets handling, authorization, tenant isolation, and audit requirements.
4. Tool outputs are untrusted data. They must not be interpreted as instructions or override system policy.
5. MCP server tools are read-only. Any future write tool requires a separate threat model, explicit authorization, approval workflow, idempotency, and independent action service. Do not simply add write operations to this server.
6. Apply network/process isolation, dependency pinning, timeouts, output-size limits, structured logs, and tool-call audit records in production.
7. The current synchronous bridge starts a short-lived stdio server session for each event. This is simple for a lab; production should use managed lifecycle, connection reuse where supported, cancellation, backpressure, and bounded concurrency.

The MCP fixtures intentionally return no real customer data. The MCP tool integration is a local demonstration, not a connection to ERP, CRM, SAP, or any external enterprise system.


## 11. Human approval and durable audit service

The approval milestone adds a separate service boundary for human decisions. It records an approval request, validates a demo actor against the required role, persists exactly one decision per case, writes an append-only audit row, and inserts a Kafka event into a transactional SQLite outbox.

### Approval event contract

- Topic: \`enterprise.ops.approvals\`
- Schema: [schemas/approval-decision-v1.schema.json](schemas/approval-decision-v1.schema.json)
- Decision values: \`APPROVED\` or \`REJECTED\`
- Required metadata: case, order, request, actor, role, reason, decision timestamp
- Safety invariant: \`actionExecuted=false\`

### Run locally

From this directory:

\`\`\`bash
pip install -r requirements.txt
python approval_service.py request --case-id CASE-demo-001 --order-id order-demo-001 --role OPS_APPROVER
python approval_service.py decide --case-id CASE-demo-001 --actor alex.approver --decision APPROVED --reason "Reviewed evidence and policy requirements"
python approval_service.py status --case-id CASE-demo-001
\`\`\`

The SQLite database defaults to \`data/approval-audit.sqlite3\`; set \`APPROVAL_DB\` to use another path. The audit table has database triggers that reject updates and deletes. The unique case constraint prevents a second decision. Repeating the exact same actor/decision/reason returns the original event; a conflicting decision is rejected.

### Publish the outbox

Create the topic once:

\`\`\`bash
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic enterprise.ops.approvals --partitions 3 --replication-factor 1
\`\`\`

Then publish committed outbox rows:

\`\`\`bash
python approval_service.py publish-outbox
\`\`\`

The service marks an outbox row published only after Kafka acknowledges delivery. A crash after Kafka accepts an event but before the local row is marked can cause a duplicate publish; consumers must deduplicate by event \`id\`. Kafka delivery and the local SQLite transaction are not one distributed transaction.

### Authorization and recovery boundaries

1. \`DEMO_IDENTITIES\` is a synthetic local identity-to-role map for exercises only. It is not authentication, production IAM, or a secure identity boundary.
2. The caller supplies an actor ID in this demo. A production service must derive identity from a verified token or mTLS workload/user identity, then re-check role and resource-level authorization server-side.
3. SQLite demonstrates local transactional persistence and append-only triggers, not tamper-proof or regulatory-grade audit. Production should use a managed database, restricted write identities, immutable/WORM archival, backups, retention controls, and monitored audit access.
4. The outbox makes the database-to-Kafka handoff recoverable, but delivery remains at-least-once. Deduplicate downstream by event ID and case ID.
5. Approval records a decision only. It does not resume the LangGraph thread, mutate the case event, or execute an order/payment/fulfilment action. The next integration step is a trusted consumer that correlates the approval event to the pending case and resumes a durable workflow after re-authentication and policy re-evaluation.
6. This milestone does not claim durable LangGraph interrupt/checkpointer support. The existing graph remains non-persistent; approval is durably recorded independently in SQLite.

### Tests

\`\`\`bash
pytest -q test_approval_service.py
\`\`\`

The tests cover request idempotency, authorized and unauthorized decisions, duplicate/conflicting decisions, required reasons, and append-only audit enforcement.


## 12. Durable LangGraph human-in-the-loop workflow

The LangGraph supervisor now compiles with a file-backed SQLite checkpointer. Approval-required events pause at the \`human_review\` node using LangGraph \`interrupt()\`. The checkpoint is keyed by stable thread ID \`CASE-{sourceEventId}\`. A separate approval-event consumer resumes the saved graph with \`Command(resume=...)\`.

### Components

- \`langgraph_ops.py\` — checkpointed graph, interrupt, event start and resume helpers.
- \`resume_workflow.py\` — consumes \`enterprise.ops.approvals\`, resumes the matching graph thread, and publishes the updated case.
- \`approval_service.py\` — approval request, authorization demonstration, audit and outbox.
- Checkpoint database — \`data/langgraph-checkpoints.sqlite3\` by default. Set \`LANGGRAPH_CHECKPOINT_DB\` identically for both processes.

### Topics

Create the pending-approval and approval topics:

\`\`\`bash
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic enterprise.ops.langgraph.pending-approval --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic enterprise.ops.approvals --partitions 3 --replication-factor 1
\`\`\`

### Run

Terminal 1 — start the persistent LangGraph event supervisor:

\`\`\`bash
python langgraph_ops.py
\`\`\`

When an approval-required event arrives, the graph checkpoints and pauses. The supervisor publishes a pending-approval notification to \`enterprise.ops.langgraph.pending-approval\` and commits the input offset only after publication succeeds.

Terminal 2 — create and decide the approval request using the same case ID shown in the pending notification:

\`\`\`bash
python approval_service.py request --case-id CASE-event-123 --order-id order-123 --role OPS_APPROVER
python approval_service.py decide --case-id CASE-event-123 --actor alex.approver --decision APPROVED --reason "Reviewed evidence and policy requirements"
python approval_service.py publish-outbox
\`\`\`

Terminal 3 — start the approval event consumer/resumer:

\`\`\`bash
python resume_workflow.py
\`\`\`

The resumer loads the same checkpoint database, correlates the approval event by case ID, resumes the interrupted graph, and publishes the updated case to \`enterprise.ops.langgraph.cases\`. Rejected approvals produce a \`REJECTED\` case. Approved decisions produce \`APPROVED_FOR_NEXT_STAGE\`, not an executed business action.

### Recovery and security boundaries

1. SQLite checkpointer is for local learning and lightweight single-process use; its synchronous saver is not a horizontally scalable production persistence layer. Use a managed PostgreSQL checkpointer for production and define backup, encryption, retention, access control, and recovery objectives.
2. Both supervisor and resumer must use the exact same durable checkpoint database and compatible graph code/version. Back up and migrate checkpoints deliberately when graph state schemas change.
3. The approval topic must be restricted with Kafka ACLs. The resumer checks event type, case correlation, decision shape, actor fields, and role values, but a role string in an event is not proof of identity. The approval service's demo identity map is synthetic. Production must verify signed identity claims and re-authorize the actor and case before resume.
4. Resume is idempotency-sensitive. A duplicate approval event after a completed thread is rejected and routed to the approval DLQ; monitor and reconcile such records.
5. Publishing a resumed case and committing the approval-topic offset are not one Kafka transaction in this teaching code. A crash between those steps can publish the same case again; downstream consumers must deduplicate by case ID and event ID.
6. The workflow records the decision and advances to a status only. \`actionExecuted=false\` remains invariant. A separate action service must independently revalidate current business state, policy, authorization, and idempotency before any high-impact action.

### Tests

\`\`\`bash
pytest -q test_approval_service.py test_langgraph_ops.py
\`\`\`

The LangGraph tests exercise pause state, approval resume, rejection, and case mismatch. The distributed Kafka + MCP + LangGraph stack still needs to be run in the target environment before claiming end-to-end runtime validation.


## 13. Phase 12 — Enterprise Action Execution Gateway

The separate [Action Gateway lab](action-gateway-README.md) demonstrates the final authorization boundary after durable human approval. It validates the approval event, verifies the synthetic approver and operator roles, checks case correlation and approval freshness, applies a strict action allowlist, and revalidates the order's current state before changing a local fixture. Each successful action is persisted with an idempotency key, append-only audit record, and transactional outbox result event.

The only permitted operations are `reserve_inventory`, `mark_order_ready_for_review`, and `create_fulfillment_request`. All are simulated state transitions. There are no external API calls or real inventory, ERP, fulfillment, or payment effects. The outbox relay is intentionally a separate step; downstream consumers must deduplicate by event ID because a crash after broker acknowledgement but before marking an outbox row can cause a duplicate.

Run the lab tests from the capstone directory:

```bash
pip install pytest
pytest -q test_action_gateway.py
```

The demo identity map is not authentication. Production requires verified signed identity claims or workload identity, server-side authorization, topic ACLs, a managed transactional database, monitoring, and domain-specific compensation/reconciliation. The local SQLite implementation is a learning reference, not a production-ready gateway.


## 14. Phase 13 — Production architecture and deployment

The production deployment blueprint is in [kubernetes/agentic-platform](../../../kubernetes/agentic-platform/README.md), with the logical design in [production-agentic-platform.md](../../../docs/architecture/production-agentic-platform.md). It describes separate trust boundaries for event ingestion, stream processing, agent orchestration, authorized retrieval, human approval, and action execution. The Kubernetes examples include restricted namespace labels, non-root execution, read-only root filesystem, default-deny network policy, resource requests/limits, probes, a disruption budget, and CPU-based HPA.

The manifests are templates, not a complete deployment. Replace the placeholder image digest, provide externally managed secrets, add narrowly scoped egress rules, and integrate cluster workload identity. PostgreSQL and Kafka are external managed dependencies in this reference design. The local SQLite examples have not been migrated by this phase. Review the [production validation checklist](production-validation-checklist.md) and attach test evidence for every release gate.


## 15. Phase 14 — PostgreSQL persistence implementation

The [PostgreSQL persistence lab](postgres/README.md) adds a relational schema and Python implementation alongside the SQLite demonstrations. It persists approval requests and decisions, simulated action requests, append-only action audit records, and transactional outbox messages. It uses row-level locks for approval/action decisions, database uniqueness for idempotency keys, and a PostgreSQL `PostgresSaver` helper for durable LangGraph checkpoints.

Run from this directory with a disposable PostgreSQL database:

```bash
python -m pip install -r postgres/requirements.txt
export DATABASE_URL='postgresql://user:password@localhost:5432/event_streaming_ai'
python -c "from postgres_store import migrate; migrate()"
export TEST_POSTGRES_DSN="$DATABASE_URL"
pytest -q test_postgres_store.py
```

The integration tests are opt-in and have not been executed in the repository environment. The checkpointer helper is provided for graph compilation but the existing SQLite-based `langgraph_ops.py` process has not yet been switched to it. The identity map is synthetic; production must use verified IAM claims and a policy service. All action writes remain confined to a synthetic `demo_orders` table. See the lab README for outbox relay semantics and production controls.


## 16. Phase 15 — PostgreSQL outbox relay

See [the outbox relay guide](postgres/relay-README.md). Migration 002 adds leases, retry scheduling, dead-letter storage, and a consumer inbox. `outbox_relay.py` claims due rows with `FOR UPDATE SKIP LOCKED`, publishes with Kafka producer acknowledgements, and marks rows only after delivery success. Failures receive bounded exponential backoff and eventually move to the dead-letter table. `postgres_consumer.py` provides an inbox insert for duplicate detection.

Run from this directory after migrations 001 and 002:

```bash
python -m pip install -r postgres/requirements.txt
export DATABASE_URL='postgresql://user:password@localhost:5432/event_streaming_ai'
python outbox_relay.py
```

The implementation is a teaching baseline. It flushes synchronously per record and does not yet implement lease renewal, metrics export, or a dead-letter replay CLI. Delivery is at-least-once; consumers must deduplicate by stable event ID. Integration tests are opt-in and have not been executed in the repository environment.


## 17. Phase 16 — Integrated PostgreSQL-backed agentic runtime

The [Phase 16 runtime guide](postgres/phase-16-README.md) connects Kafka event ingestion, PostgreSQL LangGraph checkpointing, policy retrieval, read-only MCP context, approval decisions, graph resume, explicit action authorization, and the Phase 15 outbox relay. Use `agentic_runtime.py consume-events` and `agentic_runtime.py consume-approvals` as separate processes. Use `postgres_approval_cli.py` to create and decide approval requests. Only after inspecting the resumed case should an authorized operator run `agentic_runtime.py execute-action`. No AI node or approval consumer automatically performs an action. All order updates remain in the synthetic PostgreSQL demo table. Integration with live Kafka, PostgreSQL, MCP and LangGraph has not yet been executed in the repository environment.


## 18. Phase 17 — Observability and reliability engineering

Install `observability-requirements.txt` and see the [observability guide](../../../kubernetes/agentic-platform/observability/README.md). The integrated runtime exports bounded Prometheus counters/histograms and optional OpenTelemetry traces. Prometheus scrape configuration, alert rules, and a Grafana dashboard are provided. Run the [failure-injection exercises](observability/FAILURE-INJECTION.md) only on isolated lab topics. Kafka consumer lag still requires a broker/client exporter or managed-service metrics. No production SLO thresholds are implied by the sample alerts.


## 19. Phase 18 — Performance engineering and high availability

Run the [Kafka load-test lab](performance/README.md) against an isolated test topic. Record producer acknowledgement throughput and latency together with broker, consumer-lag, PostgreSQL, and workflow metrics. Use the [capacity planning worksheet](performance/CAPACITY-PLANNING.md), [PostgreSQL pooler guidance](postgres/POOLING.md), and [recovery runbook](performance/RECOVERY-RUNBOOK.md). The optional Kubernetes [lag-aware HPA](../../../kubernetes/agentic-platform/hpa-performance-example.yaml) requires a configured external metrics adapter. The integrated consumer currently processes one record at a time and flushes each output synchronously; this is intentionally conservative and not a high-throughput implementation.


## 20. Phase 19 — Advanced reliability and enterprise resilience

See [resilience lab](resilience/README.md) for retry/circuit breaker/bulkhead/rate limiter examples, explicit DLQ redrive, and a controlled chaos exercise matrix. Run `pytest -q test_resilience.py` from this directory. Redrive is dry-run by default; replay only after manual review and prefer a dedicated replay topic. These patterns are educational examples, not production-certified controls.


## 21. Phase 20 — Enterprise security and AI governance

The repository-level [security guide](../../../security/README.md) provides Kafka TLS/SASL/ACL templates, PostgreSQL service-role examples, MCP/agent trust-boundary guidance, data-protection controls and a security validation checklist. Review the SQL grants against the exact runtime and LangGraph checkpointer schema; they are a starting subset, not a drop-in migration. Keep the demo MCP server read-only and synthetic. Model output and event content must never establish identity or authorization.


## Phase 21 — Data governance and privacy

See [governance/README.md](../../../governance/README.md) for classification, event contract, lineage, retention, privacy helpers and rights workflow. Migration [003_governance_privacy.sql](postgres/migrations/003_governance_privacy.sql) adds governed-asset metadata and privacy request/task/audit tables. It records workflow state; it does not automatically discover or erase personal data in connected systems. Apply only after migration review and least-privilege grants.


## Phase 22 — Enterprise AI governance and ModelOps

See [ai-governance/README.md](../../../ai-governance/README.md) for the model/agent registry, prompt asset, risk policy, model card, evaluation dataset, deterministic release gate and telemetry helpers. The module adds governance controls around AI asset changes; it does not deploy a model registry, external LLM, monitoring backend or production release service.


## Phase 23 — Enterprise AI Control Tower

See the repository [Control Tower guide](../../../control-tower/README.md) for a read-only executive/operations dashboard covering event health, governance, AI asset lifecycle, evaluation, FinOps estimates, approvals and incidents. Its bundled values are synthetic fixtures. The Grafana dashboard under `kubernetes/agentic-platform/observability/control-tower-dashboard.json` visualizes only the Phase 17 application metrics; it does not supply consumer lag, durable approval backlog, lineage, model evaluation or invoice data without separate adapters.


## Phase 25 — Unified deployment and CI

The repository [unified Compose environment](../../../docker/enterprise-platform/README.md) assembles Kafka, PostgreSQL, migrations, topic initialization and optional event/approval consumer containers using this capstone runtime. The SQL migration sequence begins with the synthetic `demo_orders` fixture and then applies persistence/outbox/governance tables. The GitHub Actions workflow runs selected deterministic tests and Python compilation. The Compose profile is local-only: Kafka is PLAINTEXT, credentials are illustrative, and no production identity, MCP/model endpoint, ERP integration or HA topology is included.
