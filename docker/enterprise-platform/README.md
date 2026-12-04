# Unified local enterprise platform

This Compose environment brings up Kafka, PostgreSQL, schema migrations, required Kafka topics, and optional event/approval consumers. It is a **single-node local integration environment**, not a production topology.

## Start infrastructure

From the repository root:

```bash
cp docker/enterprise-platform/.env.example docker/enterprise-platform/.env
docker compose --env-file docker/enterprise-platform/.env -f docker/enterprise-platform/compose.yaml up -d postgres kafka
docker compose --env-file docker/enterprise-platform/.env -f docker/enterprise-platform/compose.yaml run --rm migrate
docker compose --env-file docker/enterprise-platform/.env -f docker/enterprise-platform/compose.yaml run --rm topic-init
```

Inspect:

```bash
docker compose --env-file docker/enterprise-platform/.env -f docker/enterprise-platform/compose.yaml ps
```

## Start integrated consumers

```bash
docker compose --env-file docker/enterprise-platform/.env -f docker/enterprise-platform/compose.yaml --profile runtime up -d --build
```

The event consumer reads `ai.order.intelligence`; the approval consumer reads `enterprise.ops.approvals`. The existing runtime intentionally requires an explicit operator action command after a completed approved workflow. This Compose profile does not expose the simulated action CLI as an HTTP endpoint.

Stop:

```bash
docker compose --env-file docker/enterprise-platform/.env -f docker/enterprise-platform/compose.yaml --profile runtime down
```

Add `-v` only when intentionally deleting local Kafka/PostgreSQL volumes.

## Services and boundaries

- Kafka 3.9.1: single broker, replication factor 1, PLAINTEXT listeners for local development only.
- PostgreSQL 16.6: local credentials, persistent named volume.
- `migrate`: applies capstone migrations 001–003 after PostgreSQL health.
- `topic-init`: creates event, pending-approval, cases, approvals and DLQ topics.
- `event-consumer` and `approval-consumer`: optional runtime profile built from capstone requirements.

Compose uses health-gated dependency conditions so dependent services wait for infrastructure readiness. See [Docker Compose startup order](https://docs.docker.com/compose/how-tos/startup-order/).

## Environment and security

The checked-in `.env.example` contains an intentionally weak local password. Never use it outside an isolated laptop. Do not expose PostgreSQL or Kafka to untrusted networks. The local Kafka listener is unauthenticated PLAINTEXT. Production requires TLS, authenticated principals, least-privilege Kafka ACLs, PostgreSQL role separation/TLS, external secret management, network policy, backups, multi-broker Kafka, HA PostgreSQL, monitored migrations and an approved identity provider.

The Docker image installs capstone, PostgreSQL and observability Python requirements and runs as UID/GID 10001. It is a teaching runtime image, not a signed or scanned release artifact. Pin base images by digest and generate SBOM/provenance before production release.

## Integration gaps

- Compose does not start a real MCP server, model endpoint, Grafana/Prometheus, Debezium or external ERP.
- AI policy/RAG examples remain local code; no model provider credentials are included.
- PostgreSQL migration scripts create persistence/governance structures; LangGraph `PostgresSaver.setup()` remains part of runtime initialization.
- Both consumers use a metrics server; configure distinct ports and scrape targets before enabling metrics in a shared host namespace.
- Single-broker Kafka and single-PostgreSQL topology cannot validate HA, replication, failover or production throughput.

## Troubleshooting

- If migration exits, inspect PostgreSQL logs and the failing SQL migration; do not blindly drop volumes.
- If image build fails, check capstone requirements and Python package compatibility.
- For container-to-container access use `kafka:29092`, not `localhost:9092`.
- Reset only disposable local data with `docker compose ... down -v`.
