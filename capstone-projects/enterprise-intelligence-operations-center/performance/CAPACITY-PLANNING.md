# Capacity planning worksheet

No universal partition, pod, pool, or model-concurrency value is correct for every workload. Measure the system and populate this worksheet before selecting production settings.

## Workload inputs

| Input | Value to measure |
|---|---|
| Average / peak incoming events per second | |
| Event payload size p50 / p95 / max | |
| Per-event graph execution p50 / p95 / p99 | |
| Policy/RAG lookup latency p95 | |
| MCP tool latency p95 | |
| Model inference latency p95 | |
| Approval wait time (human) | |
| PostgreSQL transaction latency p95 | |
| Output events per input event | |
| Retention and replay horizon | |
| Peak burst duration and multiplier | |

## Basic calculations

- Ingress bytes/sec = events/sec × average serialized event bytes.
- Retained bytes ≈ ingress bytes/sec × retention seconds × replication factor, before compression and storage overhead.
- Consumer concurrency required ≈ peak event rate × average processing time in seconds, then add headroom based on measured tail latency and failures.
- Database connection budget = sum of max connections across all application replicas and poolers, plus migrations, monitoring, replication and administrative reserve. Keep below the database's safe connection ceiling.
- Backlog drain time ≈ queued events ÷ (sustainable processing rate − continuing ingress rate), provided processing capacity exceeds ingress.

These are first-order estimates. Validate with skew, retries, rebalances, checkpoint writes, model rate limits, and downstream bottlenecks.

## Release gate

Record the tested image digest, cluster topology, Kafka partitions/replication, PostgreSQL tier and pooler settings, model versions/limits, benchmark command, raw result, p95/p99, error rate, lag growth/drain, failover observations, and approval owner. A capacity claim is valid only for that documented configuration.
