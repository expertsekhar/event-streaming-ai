# Phase 23 — Enterprise AI Control Tower

A read-only reference dashboard consolidating the repository's event-streaming operations, data governance, AI governance/ModelOps, FinOps estimates, approval queues and policy incidents.

## Run the demonstration

From the repository root:

```bash
python -m http.server 8000
```

Open [http://localhost:8000/control-tower/](http://localhost:8000/control-tower/).

The dashboard reads `sample-data.json` in the browser. It requires no package installation and exposes no write/action controls.

## Dashboard domains

- **Executive scorecard:** streaming health, AI governance posture, privacy posture and incident count.
- **Event operations:** illustrative throughput, consumer lag, DLQ volume, publish success, workflow p95 and component health.
- **Data trust:** asset catalogue, classification coverage, lineage coverage, privacy requests and retention exceptions.
- **AI lifecycle:** registered models/agents/prompts, risk tiers, evaluation outcomes and release status.
- **FinOps:** explicitly estimated token usage and cost, with invoice reconciliation required.
- **Human oversight:** pending approvals and age, DLQ replay candidates and policy incidents.
- **Incidents:** severity, domain and current status.

## Data integrity and provenance

The bundled fixture is marked `DEMO` and `synthetic_fixture`. All numeric values and records are fabricated for interface demonstration. They are not read from Kafka, PostgreSQL, Prometheus, Grafana, an LLM provider, MLflow, a cloud billing API or an enterprise approval system. Do not use the values for operational decisions or publish them as measured performance.

The page is deliberately read-only. It cannot approve a request, promote a model, replay a DLQ record, change a policy, or execute an enterprise action.

## Connecting live data

Use a backend adapter layer rather than browser-to-database connections. A production implementation should provide independently authenticated, read-only APIs for:
1. Prometheus / managed metrics for bounded application and infrastructure aggregates.
2. Kafka exporter or managed Kafka telemetry for consumer-group lag and broker health.
3. PostgreSQL views for durable approval backlog, privacy workflow status, outbox age and audit summaries.
4. The governed data catalogue and lineage service for asset and lineage coverage.
5. The approved model registry/evaluation service for immutable AI asset versions and release evidence.
6. Provider billing exports for reconciled cost; token counts alone are not invoices.

Grafana supports Prometheus as a built-in data source and dashboards can be provisioned as code. See [Prometheus data source](https://grafana.com/docs/grafana/latest/datasources/prometheus/) and [Grafana provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/). A Grafana dashboard JSON starter is maintained in `../kubernetes/agentic-platform/observability/grafana-dashboard.json`.

### Recommended API contract

Expose a versioned aggregate endpoint such as `GET /api/v1/control-tower/summary`. Return:
- `environment`, `sourceMode`, `generatedAt`, `freshnessSeconds`, `partial` and per-domain `sourceStatus`.
- Domain metrics as bounded aggregates only; no prompts, raw events, customer identifiers, case IDs or secrets in metric labels.
- Per-source freshness and errors so stale or partial domains are visible.
- A stable schema version and explicit units/currency for each value.

### Security and operations before production

- Authenticate users with enterprise SSO; enforce role-based and domain-level authorization server-side.
- Apply least-privilege, read-only data access and separate operational action services.
- Mask or aggregate personal and commercially sensitive information; honour classification and retention rules.
- Record dashboard access and privileged drill-downs in an audit trail.
- Use TLS, secret management, network segmentation, rate limits, response-size limits and timeouts.
- Define SLOs for API availability, freshness and query latency; expose stale-data states instead of silently rendering old values.
- Never use dashboard display status as an authorization decision or a substitute for the action gateway.

## Validation

The HTML and fixture are dependency-free. Validate JSON with `python -m json.tool control-tower/sample-data.json`; serve the folder over HTTP and verify the page loads and the DEMO banner remains visible. Grafana dashboard queries require the Phase 17 metrics and a correctly configured Prometheus data source. No live adapter, Grafana instance or production telemetry connection is included in this phase.
