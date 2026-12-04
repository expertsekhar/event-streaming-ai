# Event Streaming & AI: Building Real-Time Intelligent Enterprise Systems

**Companion repository for the book by Satya Sekhar Das Mandal**

A practical, implementation-oriented codebase for designing event-driven platforms, building streaming data pipelines, and integrating real-time AI, retrieval-augmented generation (RAG), and event-triggered AI agents.

> This repository is being developed progressively alongside the book. Examples will identify their tested runtime versions, prerequisites, setup steps, expected output, and known limitations. Do not assume every planned module is complete simply because its directory exists.

## What this repository covers

- Event-driven architecture, messaging, event sourcing, CQRS, and saga patterns
- Apache Kafka producers, consumers, Kafka Streams, Kafka Connect, and schemas
- Apache Flink and Spark Structured Streaming
- Change Data Capture (CDC) with PostgreSQL and Debezium
- Streaming data platforms and lakehouse patterns, including Delta Lake
- Cloud-native streaming deployment patterns
- Real-time classification, anomaly detection, streaming RAG, and AI agents
- Governance, security, observability, reliability, and operational practices
- End-to-end intelligent enterprise capstone architectures

## Repository map

| Path | Purpose |
|---|---|
| `docs/` | Architecture notes, diagrams, design decisions, and learning guides |
| `foundations/` | Event models, messaging concepts, event sourcing, CQRS, and sagas |
| `kafka/` | Kafka producers, consumers, streams, Connect, and data contracts |
| `flink/` | Stateful and event-time stream processing examples |
| `spark-streaming/` | Spark Structured Streaming examples |
| `debezium-cdc/` | Database change capture and event publication |
| `databricks/` | Streaming lakehouse and Delta Lake examples |
| `real-time-ai/` | Event intelligence, anomaly detection, RAG, and agent workflows |
| `capstone-projects/` | Integrated enterprise scenarios |
| `docker/` | Local development environments and compose files |
| `kubernetes/` | Container orchestration examples, including the Phase 13 production deployment blueprint |
| `terraform/` | Infrastructure-as-code examples |
| `tests/` | Automated checks and integration tests |
| `exercises/` | Chapter exercises and lab instructions |

## Getting started

### Prerequisites

The exact requirements are specified per lab. Depending on the module, you may need:

- Git
- Docker Engine and Docker Compose
- Python 3.11 or later
- Java 17 or later
- Apache Kafka, Apache Flink, or Apache Spark for the relevant exercises
- Optional cloud accounts and credentials for cloud-specific labs

Do not place cloud credentials, API keys, passwords, customer data, or other secrets in this repository. Use environment variables or a local, untracked `.env` file.

### Clone

```bash
git clone https://github.com/expertsekhar/event-streaming-ai.git
cd event-streaming-ai
```

### Learning path

1. Start with `docs/learning-path.md`.
2. Read the architecture foundations in `docs/architecture/`.
3. Work through the chapter-aligned modules in sequence.
4. Run each lab using its README and verify the stated expected output.
5. Complete a capstone to connect the patterns into a coherent platform.

## Runnable Kafka labs

- [Kafka producer and consumer with Python](kafka/python/README.md)
- [Kafka reliability engineering](kafka/python/reliability-lab/README.md) — partitioning, consumer groups, retries, dead-letter routing, and idempotency.
- [Kafka Streams order analytics](kafka/streams/README.md) — Java 17 windowed customer order counts and revenue.
- [PostgreSQL + Debezium CDC](debezium-cdc/README.md) — capture inserts, updates, and deletes through Kafka Connect.
- [Apache Flink order intelligence](flink/orders/README.md) — event-time windows, watermarks, customer aggregates, and high-value order alerts.
- [Spark Structured Streaming order analytics](spark-streaming/orders/README.md) — Kafka ingestion, JSON parsing, event-time watermarks, windowed metrics, and checkpoint recovery.
- [Bronze–Silver–Gold Delta Lake](databricks/delta-lake/README.md) — Kafka-to-Delta streaming lakehouse with validation, deduplication, quarantine, and Gold aggregates.
- [Event-triggered order intelligence](real-time-ai/order-intelligence/README.md) — bounded event-driven agent, policy gate, human approval flag, and DLQ handling.
- [Enterprise Intelligence Operations Center](capstone-projects/enterprise-intelligence-operations-center/README.md) — integrated event-to-case capstone with deterministic and checkpointed LangGraph workflows, policy retrieval, read-only MCP tools, human approval decisions, SQLite audit/outbox, interrupt/resume, and a simulated action gateway.
- [Phase 13 production deployment blueprint](kubernetes/agentic-platform/README.md) — Kubernetes deployment patterns, pod security, network policy, autoscaling, observability, and production readiness guidance.
- [Production architecture](docs/architecture/production-agentic-platform.md) and [validation checklist](capstone-projects/enterprise-intelligence-operations-center/production-validation-checklist.md).
- [Phase 14 PostgreSQL persistence](capstone-projects/enterprise-intelligence-operations-center/postgres/README.md) — PostgreSQL approval/action persistence, idempotency, audit/outbox schema, and LangGraph PostgresSaver integration helper.
- [Phase 15 PostgreSQL-to-Kafka outbox relay](capstone-projects/enterprise-intelligence-operations-center/postgres/relay-README.md) — leased multi-worker relay, bounded retry, dead-letter archival, and consumer inbox deduplication.
- [Phase 16 integrated agentic runtime](capstone-projects/enterprise-intelligence-operations-center/postgres/phase-16-README.md) — PostgreSQL-backed LangGraph event/approval consumers, approval CLI, explicit action boundary, and unified architecture.
- [Phase 17 observability stack](kubernetes/agentic-platform/observability/README.md) — OpenTelemetry traces, Prometheus metrics, Grafana dashboard, alert rules, and controlled failure-injection exercises.
- [Phase 18 performance engineering](capstone-projects/enterprise-intelligence-operations-center/performance/README.md) — Kafka load testing, capacity planning, connection pooling, backpressure, scaling, and HA recovery runbooks.
- [Phase 12 Action Execution Gateway](capstone-projects/enterprise-intelligence-operations-center/action-gateway-README.md) — independently validates approval, role, action allowlist, state transition, and idempotency before a synthetic-only action; writes an append-only audit record and transactional outbox.




## Phase 28 — Recovery and controlled chaos drills

The [Phase 28 recovery drill](capstone-projects/enterprise-intelligence-operations-center/integration/PHASE-28-README.md) provides an opt-in, dry-run-first Docker Compose restart harness for the local Kafka and PostgreSQL services, plus optional consumer-container restarts. It records restart/readiness timing and never deletes volumes. This is single-node process-recovery evidence only—not Kafka failover, PostgreSQL HA, or production chaos certification.

## Book alignment

The repository follows the book's 25-chapter structure. The mapping is maintained in [docs/book-alignment.md](docs/book-alignment.md). A module may support more than one chapter, and some chapters may share common infrastructure.

## Engineering principles

- **Reproducibility:** pin versions where practical and document environment assumptions.
- **Correctness:** explain delivery semantics, ordering, retries, deduplication, and failure handling.
- **Security:** least privilege, secret hygiene, encryption, and safe defaults.
- **Observability:** expose useful logs, metrics, traces, lag, and processing health.
- **Responsible AI:** make model use, confidence, data lineage, human review, and action authorization explicit.
- **No silent side effects:** AI-generated recommendations must not directly trigger high-impact business actions without appropriate policy and authorization controls.

## Event-Driven Agentic Architecture (EDAA)

The book introduces **Event-Driven Agentic Architecture (EDAA)** as a proposed design framework: business events can initiate bounded agent workflows; agents retrieve authorized context and reason within explicit policies; approved outcomes are emitted as new events. EDAA is a framework proposed in the book, not an industry standard.

See [docs/architecture/edaa-reference-architecture.md](docs/architecture/edaa-reference-architecture.md).

## Status

The repository includes progressive Kafka, CDC, Flink, Spark, Delta Lake, real-time AI, LangGraph, policy retrieval, MCP, and human-approval examples. Runtime requirements and demonstration limitations are documented per lab; not every distributed stack has been independently executed.

## License

The project license will be stated in `LICENSE` before code contributions are accepted. Until then, all rights are reserved by the repository owner unless a file explicitly states otherwise.

## Author

**Satya Sekhar Das Mandal**


## Phase 19 — Advanced reliability and enterprise resilience

The [resilience lab](capstone-projects/enterprise-intelligence-operations-center/resilience/README.md) adds bounded retries with jitter, circuit breaker states, bulkheads, local rate limiting, controlled DLQ redrive, and chaos-exercise guidance. Run `pytest -q test_resilience.py` from the capstone directory. DLQ redrive defaults to dry-run and should target a dedicated replay topic after manual review. These examples are instructional and require environment-specific validation before production use.


## Phase 20 — Enterprise security and AI governance

See [security/README.md](security/README.md) for Kafka TLS/SASL and ACL templates, PostgreSQL non-login role grants, MCP/agent trust boundaries, data protection, and a security validation checklist. The local Docker Compose stack remains plaintext and demo-only; the security templates are separate deployment examples and must be adapted and validated before use.


## Phase 21 — Enterprise data governance and privacy engineering

See [governance/README.md](governance/README.md) for the classification taxonomy, governed event contract, OpenLineage example, retention policy template, privacy engineering helpers, and privacy-rights workflow. The companion PostgreSQL migration adds governed asset metadata, privacy request/task tracking, and append-only governance audit metadata. These are engineering examples, not legal advice or a complete DPDP compliance implementation.


## Phase 22 — Enterprise AI governance and ModelOps

See [ai-governance/README.md](ai-governance/README.md) for model/agent inventory, prompt versioning, risk tiers, model cards, synthetic evaluation, release approval gates, usage-cost estimation and telemetry summaries. The code is a deterministic teaching baseline; it does not call an external model or deploy a registry/monitoring service.


## Phase 23 — Enterprise AI Control Tower

Open the [Enterprise AI Control Tower](control-tower/README.md) for the read-only reference UI, synthetic dashboard fixture, versioned data contract, and Grafana operations dashboard. Run `python -m http.server 8000` from the repository root and visit `http://localhost:8000/control-tower/`. The UI is explicitly marked DEMO; it is not connected to production telemetry, data stores, model providers or billing APIs.


## Phase 24 — Zero-trust security and agent runtime hardening

See [security/phase-24-validation.md](security/phase-24-validation.md) and [the agent tool gateway](security/agent-tool-gateway/README.md). This phase adds a deterministic read-only tool allowlist, verified-principal contract, argument validation, adversarial policy tests, a restricted Kubernetes workload template and a supervisor-only NetworkPolicy. It complements the Phase 20 Kafka/PostgreSQL templates. Identity-token verification, production MCP integration, live cluster enforcement and penetration testing remain deployment tasks.


## Phase 25 — Unified deployment and delivery pipeline

The [unified local platform](docker/enterprise-platform/README.md) provides a Docker Compose stack for Kafka, PostgreSQL, ordered SQL migrations, topic initialization and optional integrated event/approval consumers. The [CI workflow](.github/workflows/ci.yml) compiles Python modules and runs deterministic capstone, AI governance and agent authorization tests. Review the [production readiness scorecard](docker/enterprise-platform/production-readiness-scorecard.md) before any deployment. The Compose environment is single-node and uses local PLAINTEXT Kafka; it is not production-ready or HA.


## Phase 26 — End-to-end validation and release engineering

Added a PostgreSQL-gated end-to-end test for durable approval → simulated action → transactional outbox, an integration test guide, release engineering checklist, and SHA-256 source manifest generator. CI now validates the Compose model, builds the local runtime image, and includes the gated integration test (which skips unless `TEST_POSTGRES_DSN` is configured). See [Phase 26 validation record](release/PHASE-26-VALIDATION.md), [integration guide](capstone-projects/enterprise-intelligence-operations-center/integration/README.md), and [release guide](release/README.md). Kafka broker delivery, live workflow/MCP/LLM, image scanning, SBOM attestation and production-like load/failover remain external validation tasks.
