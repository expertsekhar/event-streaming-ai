# Phase 17 — Observability stack

This folder contains starter Prometheus scrape configuration, alert rules, and a Grafana dashboard for the Python agentic runtime. The runtime exposes Prometheus metrics on port 9464 and optionally exports OpenTelemetry traces through OTLP/gRPC.

## Runtime setup

From the capstone directory:

```bash
python -m pip install -r requirements.txt
python -m pip install -r postgres/requirements.txt
python -m pip install -r observability-requirements.txt
export METRICS_PORT=9464
export OTEL_SERVICE_NAME=enterprise-agentic-runtime
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
python agentic_runtime.py consume-events
```

The approval consumer and action CLI should run as separate processes. Configure each process with the same telemetry endpoint and distinct `OTEL_SERVICE_NAME` values. If no OTLP endpoint is set, tracing uses the OpenTelemetry no-op provider; Prometheus metrics remain available.

## Signals

- Counters: processed events, Kafka publish outcomes, processing errors, DLQ events, action requests.
- Histogram: event/approval workflow duration.
- Gauge: approval-waiting operations within a process.
- Traces: event processing, graph invocation, approval resume, and Kafka publication; trace context is propagated in Kafka headers by the runtime.

Metrics use bounded labels such as workflow stage, destination topic category, and outcome. Do not add order IDs, case IDs, customer IDs, email addresses, raw event payloads, policy excerpts, prompts, or tokens as metric labels or span attributes. Keep high-cardinality identifiers in access-controlled logs or trace links only when approved by data policy.

## Prometheus and Grafana

Configure Prometheus using `prometheus.yml` and load `alert-rules.yml`. Import `grafana-dashboard.json` into Grafana or provision it through your platform's dashboard-as-code process. The dashboard assumes Prometheus is the data source; set that data source in the target Grafana environment.

Kafka broker and consumer-group lag require broker/client exporter or managed Kafka metrics in addition to application metrics. Do not infer consumer lag from application counters. Use Kafka's consumer group and poll/commit metrics, plus broker offset metrics, to identify stalled consumers and growing lag. The sample dashboard is application-level, not a complete Kafka cluster dashboard.

## Alert thresholds

The starter alert rules use illustrative thresholds. Calibrate them against measured baselines and agreed SLOs. The approval-waiting gauge is process-local and is not a durable cluster-wide queue count. In production, derive approval backlog and age from PostgreSQL and expose a bounded aggregate metric.

## Limitations

- OTLP export uses insecure gRPC for local development. Production must use TLS, authenticated collectors, network policies, and secret-managed credentials.
- This starter instruments the Python integrated runtime; Kafka brokers, PostgreSQL, Kubernetes, model endpoints, and MCP subprocesses need their own exporters/instrumentation.
- Consumer lag is not directly measured by this Python app. Deploy a Kafka exporter or managed-service metrics integration.
- No production SLOs or alert thresholds are prescribed by this sample.


## Phase 23 — Control Tower dashboard

A consolidated [Grafana Control Tower dashboard](control-tower-dashboard.json) reuses the Phase 17 bounded application metrics for event throughput, workflow latency, publish outcomes, DLQ activity, action requests and approval-request emission. It does not magically add telemetry for Kafka consumer lag, durable PostgreSQL approval age, data lineage, model evaluation or cloud invoices; configure separate exporters and read-only data adapters for those domains. The browser-based [Enterprise AI Control Tower](../../../../control-tower/README.md) includes synthetic fixtures and is clearly labelled DEMO until real adapters are implemented.
