# Phase 13 — Production Deployment Blueprint

This directory provides Kubernetes-oriented deployment patterns for the Event Streaming & AI capstone. It is a reference blueprint, not a turnkey production installation. Replace image, secret, domain, storage, policy, and endpoint placeholders with approved environment values.

## Deployment model
- Run API and consumer workloads as separate Deployments and consumer groups.
- Use managed PostgreSQL for durable LangGraph checkpoints, approvals, and outbox/inbox state; do not use the local SQLite demos in production.
- Use managed Kafka or a properly operated cluster with TLS, authentication, ACLs, quotas, replication, and tested retention.
- Keep model/retrieval services internal and authenticated; agents receive scoped read capabilities only.
- Keep the action gateway as a separate authorization boundary.
- Source secrets from an external secret manager; never commit values.
- Export traces, metrics, and logs through OpenTelemetry.

## Files
- namespace.yaml — namespace with restricted pod-security labels.
- service-account.yaml — workload identity boundary.
- operations-deployment.yaml — example internal workload and Service.
- network-policy.yaml — default-deny plus DNS egress; add reviewed dependency rules for the target CNI.
- pod-disruption-budget.yaml and hpa.yaml — availability and scaling examples.
- observability/ — OpenTelemetry Collector, Prometheus scrape/alert configuration, Grafana dashboard, and Phase 17 guide.

## Apply order
1. Customize all manifests and use immutable image digests.
2. Create namespace and service account.
3. Configure workload identity, external secrets, TLS trust, Kafka ACLs, and database roles.
4. Add required Kafka, PostgreSQL, identity-provider, model endpoint, and telemetry network rules.
5. Apply workloads only after probes and resource requests are tuned.
6. Verify readiness, lag, connection pools, checkpoint latency, traces, and alert delivery.

```bash
kubectl apply -f namespace.yaml
kubectl apply -f service-account.yaml
# Configure secrets and reviewed network rules before workloads.
kubectl apply -f network-policy.yaml
kubectl apply -f operations-deployment.yaml
kubectl apply -f pod-disruption-budget.yaml
kubectl apply -f hpa.yaml
```

## Production decisions
- PostgreSQL HA/failover, pooling, backups, PITR, encryption, migrations, and checkpoint retention.
- Kafka partitions, replication, min ISR, consumer strategy, ACLs, schema compatibility, and DR.
- Identity provider, service-to-service authentication, user delegation, approval expiry/revocation, and separation of duties.
- Data classification, tenant isolation, PII minimization, retention/deletion, and audit immutability.
- SLOs for event acceptance, processing, approval, action completion, and recovery.
- Model versioning, prompt governance, evaluation gates, fallbacks, and inference budgets.

The manifests use placeholder images and example settings. Kafka and PostgreSQL are intentionally external dependencies; stateful production services need their own HA and recovery design. The sample default-deny network policy blocks unspecified traffic until dependency-specific egress rules are added. Kubernetes deployment alone does not establish production readiness.


## Phase 17 observability

See [observability/README.md](observability/README.md) for runtime instrumentation, Prometheus scrape configuration, alert rules, Grafana dashboard, and failure-injection exercises. The sample runtime exposes application metrics on port 9464 and can export OTLP traces. Add a Kafka exporter or managed Kafka metrics integration for consumer lag; the application metrics endpoint does not calculate broker offsets or group lag.


## Phase 18 performance and scaling

The [performance lab](../../capstone-projects/enterprise-intelligence-operations-center/performance/README.md) includes a configurable Kafka producer benchmark, test matrix, backpressure guidance, and [capacity planning](../../capstone-projects/enterprise-intelligence-operations-center/performance/CAPACITY-PLANNING.md). The [lag-aware HPA example](hpa-performance-example.yaml) is optional and requires a metrics adapter exposing the named consumer lag metric. The standard HPA remains CPU-based. Review the [recovery runbook](../../capstone-projects/enterprise-intelligence-operations-center/performance/RECOVERY-RUNBOOK.md) before production adaptation.


## Phase 20 security baseline

See the repository [security guide](../../security/README.md) for Kafka authentication/authorization templates, PostgreSQL role grants, agent/MCP trust boundaries and security validation checks. The sample manifests and local compose stack are not a fully hardened deployment. Configure identity, secret delivery, TLS, ACLs, database grants and egress policy for the target environment before rollout.


## Phase 24 secure workload and tool boundary

Review [secure-workload-template.yaml](secure-workload-template.yaml) and [agent-tool-gateway-network-policy.yaml](agent-tool-gateway-network-policy.yaml). The template follows Restricted Pod Security settings and allows ingress only from the operations supervisor pod selector, with no egress. Adapt labels, image digest, probes, ports and dependency policies to the actual gateway deployment. Validate using the target cluster's admission controller and CNI; a YAML manifest alone does not prove enforcement.
