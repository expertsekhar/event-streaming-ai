# Learning Path

This path moves from event fundamentals to a complete event-driven intelligent platform.

## Stage 1 — Foundations

Understand events, envelopes, keys, partitions, ordering, delivery semantics, consumer groups, replay, event sourcing, CQRS, and sagas.

**Outcome:** design a domain event contract and explain how it behaves under retries, duplicates, and partial failure.

## Stage 2 — Kafka engineering

Build producers and consumers, manage offsets, configure partitions, use Kafka Streams and Connect, and evolve schemas safely.

**Outcome:** implement a reliable event pipeline with explicit delivery and schema-compatibility decisions.

## Stage 3 — Stream processing

Use Flink and Spark Structured Streaming to process unbounded data, event time, windows, late events, state, and checkpoints.

**Outcome:** build a stateful streaming computation and validate recovery behavior.

## Stage 4 — Enterprise data integration

Capture database changes with CDC, transform events, and land curated data into a streaming lakehouse.

**Outcome:** build a traceable operational-to-analytical pipeline.

## Stage 5 — Real-time AI

Add event classification, anomaly detection, retrieval over changing knowledge, and bounded AI-agent workflows.

**Outcome:** create an event-triggered AI workflow with policy checks, observability, and human approval where appropriate.

## Stage 6 — Capstones

Integrate the building blocks into enterprise scenarios such as fraud intelligence, supply-chain monitoring, smart manufacturing, customer intelligence, and agentic operations.

**Outcome:** explain an end-to-end architecture, its trade-offs, operational controls, and failure recovery.

## Suggested working method

For every lab:

1. Read the objective and architecture first.
2. Inspect the event schema and configuration.
3. Run the baseline example unchanged.
4. Verify the expected output.
5. Introduce one failure or edge case.
6. Run tests and inspect logs/metrics.
7. Record what the lab demonstrates and what it does not demonstrate.

## First runnable milestone: Kafka with Python

The first implementation lab is available at [kafka/python](../kafka/python/README.md). It uses the local KRaft broker in [docker/kafka](../docker/kafka/README.md), a Python producer, a consumer group, and unit tests for the event contract.

## Kafka reliability milestone

After the first producer/consumer lab, complete [Kafka Reliability Engineering](../kafka/python/reliability-lab/README.md). It covers partition-key choices, consumer-group parallelism, manual offset commits, retry/DLQ routing, and an SQLite inbox for idempotent business processing. The examples make their delivery-semantics boundaries explicit.

## Kafka Streams milestone

Complete [Kafka Streams real-time order analytics](../kafka/streams/README.md). Build the Java 17 topology, re-key order events by customer, calculate one-minute event-time window aggregates, and publish metric updates to a downstream topic. The lab documents timestamp, currency, state-store, and delivery-guarantee boundaries.

## Change Data Capture milestone

Complete [PostgreSQL + Debezium CDC](../debezium-cdc/README.md). Start PostgreSQL, Kafka, and Kafka Connect; register the Debezium connector; then inspect initial snapshot, insert, update, and delete events. Pay particular attention to replication slots, connector offsets, event keys, and duplicate-safe downstream processing.

## Apache Flink milestone

Complete [Apache Flink event-time order intelligence](../flink/orders/README.md). Consume Kafka order events, assign event timestamps and watermarks, calculate customer-level tumbling-window metrics, route high-value events to an alert topic, and inspect checkpointing and delivery guarantees.

## Spark Structured Streaming milestone

Complete [Spark Structured Streaming order analytics](../spark-streaming/orders/README.md). Read Kafka events, parse the event contract, apply event-time watermarks, calculate customer-level window aggregates, and publish the results to Kafka. Compare checkpoint recovery and late-event handling with the Flink implementation.

## Streaming lakehouse milestone

Complete [Bronze–Silver–Gold Delta Lake](../databricks/delta-lake/README.md). Ingest raw Kafka events into Bronze, parse and validate into Silver, quarantine malformed records, deduplicate within a watermark horizon, and produce currency-aware Gold aggregates. Explore Delta history, time travel, schema evolution, and recovery.

## Event-triggered AI milestone

Complete [Event-Triggered Order Intelligence](../real-time-ai/order-intelligence/README.md). Consume order events, validate their envelope, classify them with transparent baseline rules, apply a human-approval policy for high-value orders, and publish recommendations to Kafka. Invalid events are routed to a dead-letter topic. The agent recommends; it does not execute business actions.

## Enterprise Intelligence Operations Center capstone

Complete [Enterprise Intelligence Operations Center](../capstone-projects/enterprise-intelligence-operations-center/README.md). Connect order events, the Phase 8 intelligence agent, a supervisor coordinating bounded risk and operations specialists, case publication, human-review routing, and dead-letter handling. Treat this as a deterministic reference implementation; LangGraph, RAG, MCP, durable audit, and production action services are documented extension points.

## LangGraph supervisor milestone

Run the LangGraph implementation in `capstone-projects/enterprise-intelligence-operations-center/langgraph_ops.py`. Trace the validation, risk-assessment, conditional policy-routing, and case-construction nodes. Compare its explicit graph with the simpler deterministic orchestrator. The current graph is not backed by a durable checkpointer and does not itself perform authenticated human approval, RAG retrieval, MCP tool execution, or business actions.

## Policy retrieval and evidence-grounded operations

Explore capstone-projects/enterprise-intelligence-operations-center/policy_rag.py and the policy-knowledge corpus. Run the PolicyRetriever tests, then inspect policyEvidence in LangGraph case events. The teaching implementation uses TF-IDF sparse-vector ranking, applies a static document-clearance filter before indexing, and routes cases to human review when no relevant evidence is found. It does not generate answers with an LLM or replace production identity-based document authorization. The next section adds a local stdio MCP server with read-only order/customer lookup, operations status, and policy search tools; LangGraph selects an allowlisted subset and includes results in the case event.


## Human approval and durable audit milestone

In \`capstone-projects/enterprise-intelligence-operations-center\`, use \`approval_service.py\` to create a case approval request, record an authorized demo decision, inspect status, and publish the durable outbox to \`enterprise.ops.approvals\`. Run \`pytest -q test_approval_service.py\`. The local identity map is synthetic; SQLite is a teaching audit store; Kafka delivery is at-least-once; and approval does not execute a business action or resume the current non-persistent LangGraph graph.


## Durable LangGraph approval and resume

Run \`langgraph_ops.py\` with the file-backed SQLite checkpointer, inspect the pending-approval notification, record a decision using \`approval_service.py\`, publish its outbox, and run \`resume_workflow.py\` against the same checkpoint database. The resumer validates the case correlation and resumes the interrupted \`human_review\` node using LangGraph \`Command(resume=...)\`. Approved cases advance only to \`APPROVED_FOR_NEXT_STAGE\`; rejected cases close as \`REJECTED\`. Neither path executes a business action. See Section 12 of the capstone README for topic setup, process order, recovery, and security boundaries.


## Phase 12 — Enterprise Action Execution Gateway

Complete [the Action Execution Gateway](../capstone-projects/enterprise-intelligence-operations-center/action-gateway-README.md). Submit an approved case to the strict action allowlist, validate the synthetic approver and operator roles, enforce order-state transitions, and use an idempotency key to prevent duplicate effects. Inspect the append-only audit and outbox records, then run the compensation exercise. This lab changes only a local synthetic order fixture; it does not call ERP, inventory, payment, or fulfillment systems. The demo identity map is not production authentication.


## Phase 13 — Production platform architecture and deployment

Study [the production agentic platform architecture](architecture/production-agentic-platform.md), then review the [Kubernetes deployment blueprint](../kubernetes/agentic-platform/README.md). Inspect pod security, service identity, default-deny networking, disruption budgets, autoscaling, and OpenTelemetry examples. Complete the [production validation checklist](../capstone-projects/enterprise-intelligence-operations-center/production-validation-checklist.md) with evidence before describing the platform as production-ready. This phase provides deployment patterns and control requirements; it does not claim that the repository's SQLite demo services have already been migrated to PostgreSQL or deployed to Kubernetes.


## Phase 14 — PostgreSQL production persistence

Complete the [PostgreSQL persistence lab](../capstone-projects/enterprise-intelligence-operations-center/postgres/README.md). Apply the relational migration, create and decide an approval, execute a simulated allowlisted action, and inspect the outbox. Review the PostgreSQL-backed LangGraph `PostgresSaver` helper and compare its lifecycle with the local SQLite saver. Set `TEST_POSTGRES_DSN` to a disposable PostgreSQL database to enable the integration tests. These tests have not been run in the repository environment; do not treat the presence of the code as runtime validation. The sample identity map remains synthetic, and the action updates only a demo order table.


## Phase 15 — Reliable PostgreSQL-to-Kafka outbox relay

Complete the [outbox relay lab](../capstone-projects/enterprise-intelligence-operations-center/postgres/relay-README.md). Apply migration 002, start one or more relay workers, inspect leased claims, simulate a broker failure, and review retry/dead-letter state. Use the PostgreSQL inbox helper to deduplicate consumer events in the same transaction as their business update. The relay is at-least-once across PostgreSQL and Kafka; broker acknowledgement followed by a relay crash can still cause a duplicate. Integration tests are opt-in and have not been run in the repository environment.


## Phase 16 — End-to-end agentic runtime

Complete the [integrated PostgreSQL-backed agentic runtime](../capstone-projects/enterprise-intelligence-operations-center/postgres/phase-16-README.md). Run separate Kafka consumers for intelligence events and approval decisions, both using the same PostgreSQL LangGraph checkpointer. Use the PostgreSQL approval CLI to record decisions and the outbox relay to publish them. Review the resumed case before explicitly invoking the simulated action gateway. The action is never automatically executed merely because an approval event arrives. The full PostgreSQL/Kafka/MCP/LangGraph stack has not yet been runtime-validated in the repository environment.


## Phase 17 — Enterprise observability and reliability engineering

Complete the [observability guide](../kubernetes/agentic-platform/observability/README.md). Install the capstone's `observability-requirements.txt`, configure the OTLP endpoint, expose the Prometheus metrics endpoint, and load the starter alert rules and Grafana dashboard. Run the [controlled failure-injection exercises](../capstone-projects/enterprise-intelligence-operations-center/observability/FAILURE-INJECTION.md) only against isolated lab topics. Validate trace propagation, latency distributions, publish outcomes, DLQ rates, and recovery behavior. The sample does not itself measure Kafka consumer lag or provide production-calibrated SLOs; add a Kafka exporter or managed-service metrics integration.


## Phase 18 — Performance, scalability and high availability

Complete the [performance engineering lab](../capstone-projects/enterprise-intelligence-operations-center/performance/README.md). Run the producer benchmark only against an isolated Kafka topic, measure p50/p95/p99 and acknowledged throughput, then capture consumer lag, PostgreSQL pool wait, checkpoint latency and model/MCP latency. Review [capacity planning](../capstone-projects/enterprise-intelligence-operations-center/performance/CAPACITY-PLANNING.md), [PostgreSQL pooling](../capstone-projects/enterprise-intelligence-operations-center/postgres/POOLING.md), and the [recovery runbook](../capstone-projects/enterprise-intelligence-operations-center/performance/RECOVERY-RUNBOOK.md). The optional [lag-aware HPA example](../kubernetes/agentic-platform/hpa-performance-example.yaml) requires an external metrics adapter and a correctly mapped Kafka consumer-group lag metric. The existing runtime's per-record synchronous publish remains a known throughput bottleneck; do not infer production capacity from the producer-only benchmark.


## Phase 19 — Advanced reliability and enterprise resilience

Study the [resilience lab](../capstone-projects/enterprise-intelligence-operations-center/resilience/README.md), run the resilience unit tests, then rehearse bounded retry, circuit breaker, bulkhead, rate limiting and controlled DLQ redrive. Use the chaos exercise matrix to test model/MCP timeouts, PostgreSQL outage, Kafka interruption, slow consumers and duplicate replay. Record evidence and recovery time; do not treat pod restart as proof of resilience.


## Phase 20 — Enterprise security, zero trust and AI governance

Review the [security guide](../security/README.md), then adapt the Kafka TLS/SASL and ACL examples to an isolated secured cluster. Review the PostgreSQL non-login roles and grants against the actual schema and all SQL paths before applying. Validate MCP authorization at the server boundary, treat events/documents/tool outputs as untrusted, and verify that agent output cannot bypass the separate action gateway. Complete all 12 security validation checks and record evidence. The local Compose environment remains an intentionally plaintext learning stack and is not a production security baseline.


## Stage 7 — Data governance and privacy engineering

Work through [governance/README.md](../governance/README.md). Review the classification model, validate the order-event JSON Schema, inspect the OpenLineage event, and run the [privacy engineering tests](../governance/privacy/README.md). Then review the [privacy rights workflow](../governance/privacy/rights-workflow.md) and migration 003. Map each control to your organisation's actual data inventory, approved retention schedule, privacy notices and legal requirements before deployment.


## Stage 8 — Enterprise AI governance and ModelOps

Complete [ai-governance/README.md](../ai-governance/README.md). Review the model registry, prompt asset, model card and risk policy. Run the deterministic evaluation and governance tests. Practise a failed release gate, missing approval and rollback-target check. Map the sample metrics to production telemetry and establish risk-owner thresholds before deployment. No external model is called by these examples.


## Stage 9 — Enterprise AI Control Tower

Run the [Control Tower reference UI](../control-tower/README.md) and inspect the data contract and sample fixture. Trace each dashboard domain back to its source of truth: Prometheus for application metrics, Kafka exporters for consumer lag, PostgreSQL for durable approval/outbox state, the governed catalogue for data lineage, the AI registry/evaluation service for model lifecycle, and provider invoices for reconciled FinOps. Keep the fixture labelled synthetic; implement authenticated read-only adapters and source freshness before using operational data. Import the [Grafana control-tower dashboard](../kubernetes/agentic-platform/observability/control-tower-dashboard.json) only after configuring the Prometheus data source.


## Phase 24 — Zero-trust security and AI agent hardening

Review [the Phase 24 security runbook](../security/phase-24-validation.md), run the [agent tool gateway policy tests](../security/agent-tool-gateway/README.md), and inspect the restricted [Kubernetes workload](../kubernetes/agentic-platform/secure-workload-template.yaml) and [network policy](../kubernetes/agentic-platform/agent-tool-gateway-network-policy.yaml). Then validate Kafka ACLs and PostgreSQL effective grants in an isolated environment. The policy module expects claims from verified identity middleware; it is not an OIDC verifier, MCP server, or production authorization service. Complete the runbook's negative tests and retain evidence before deployment.


## Phase 25 — Unified deployment and CI/CD

Follow the [local platform deployment guide](../docker/enterprise-platform/README.md). Start Kafka/PostgreSQL, apply the ordered SQL migrations, initialize topics, then optionally build and run the two integrated consumers. Inspect the GitHub Actions workflow and production readiness scorecard. This lab validates a single-node local composition only; it does not prove production HA, security, scale or external-system integration.




## Phase 28 — Recovery and controlled chaos drills

Use the [Phase 28 recovery guide](../capstone-projects/enterprise-intelligence-operations-center/integration/PHASE-28-README.md) after Phase 27. Start with the dry run, then explicitly execute a local Kafka/PostgreSQL restart and capture readiness timing. The script never removes volumes. Treat this as local process recovery only; it does not prove broker failover, database HA, consumer-group recovery, or production RTO/RPO.

## Phase 26 — End-to-end testing and release engineering

Run the [PostgreSQL-backed end-to-end test](../capstone-projects/enterprise-intelligence-operations-center/integration/README.md) against a disposable database. It validates the durable approval/action/outbox chain using synthetic orders and simulated actions. The CI workflow also validates Docker Compose and builds the runtime image. Use the [release checklist](../release/README.md) and [validation record](../release/PHASE-26-VALIDATION.md) to capture Kafka broker integration, duplicate replay, performance, failure recovery, SBOM, vulnerability and release evidence. A skipped database test is not a pass.
