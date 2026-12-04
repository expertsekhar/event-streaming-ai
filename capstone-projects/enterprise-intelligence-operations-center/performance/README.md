# Phase 18 — Performance engineering lab

Run against a dedicated Kafka test cluster and a dedicated topic. Never load-test production without a reviewed change plan, capacity agreement, and rollback owner.

## Producer benchmark

Install the capstone requirements and create the test topic first:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
python performance/kafka_load_test.py --topic phase18.loadtest \
  --records 100000 --payload-bytes 512 --compression lz4 \
  --linger-ms 10 --batch-size 65536
```

Run a controlled offered rate:

```bash
python performance/kafka_load_test.py --topic phase18.loadtest \
  --records 60000 --rate 1000 --compression zstd
```

The benchmark reports producer acknowledgement latency and acknowledged records/sec. It does not measure consumer lag, end-to-end graph duration, PostgreSQL checkpoint throughput, or AI model latency. Capture broker metrics, consumer group offsets, app traces, DB pool wait time and node resource use during the same run.

## Test matrix

Change one variable at a time, repeat each run at least three times, and record environment details:

| Dimension | Suggested experiments |
|---|---|
| Payload | 256 B, 1 KB, 8 KB, 64 KB |
| Compression | none, lz4, zstd |
| Batching | 16 KB, 64 KB, 128 KB |
| Linger | 0, 5, 10, 25 ms |
| Offered rate | 100, 500, 1,000, 5,000 records/sec |
| Partitions | 3, 6, 12 (recreate isolated topic) |
| Consumers | 1, 3, 6, 12 within available partition count |

Do not select a production configuration from a single benchmark. Measure throughput, p50/p95/p99 latency, CPU, network, broker disk, under-replicated partitions, request queue time, consumer lag, rebalances, and error/retry rate.

## Partition and consumer-group design

- A partition is the unit of ordering and parallelism within a topic.
- A consumer group cannot usefully process more active partitions than it has consumers; extra consumers can remain idle.
- Keep records with the same business aggregate key on the same partition when per-aggregate ordering is required.
- More partitions increase parallelism but also increase open files, replication traffic, metadata, and recovery work.
- Choose partition count from measured peak throughput per partition, required consumer parallelism, retention, and growth headroom. Validate key skew; a hot key cannot be fixed simply by adding consumers.

## Runtime bottleneck to understand

The current integrated reference consumer processes one record at a time and synchronously flushes each output publication before committing the source offset. This deliberately simple sequence makes the publish-before-offset rule visible, but it is a throughput bottleneck. Do not claim high-throughput performance for the Phase 16 runtime. A production evolution should use bounded in-flight work, delivery callbacks, per-partition offset tracking, and commit only the highest contiguous successfully completed offset for each partition. Preserve idempotency/outbox semantics across crash windows. Never commit past an unacknowledged output.

## Backpressure and concurrency

- Bound in-flight records and pending Kafka producer bytes.
- Pause assigned partitions when downstream DB or model capacity is exhausted; resume after pressure falls.
- Set explicit timeouts for MCP, model, policy retrieval, and PostgreSQL calls.
- Use separate concurrency budgets for event parsing, graph execution, and external model calls.
- Avoid retry storms: exponential backoff with jitter, retry budgets, circuit breakers, and DLQ policy.
- Scale consumers based on lag and oldest-message age as well as CPU; scale-down must respect in-flight work and rebalance safety.

## Acceptance criteria (set targets before the test)

- Sustained offered rate for a defined duration without unbounded lag growth.
- p95/p99 end-to-end processing latency within agreed SLO.
- No lost acknowledged business events during worker/broker/database restart exercises.
- Duplicate deliveries do not duplicate business effects (inbox/idempotency checks).
- Consumer lag returns to baseline after a burst.
- PostgreSQL connection count remains within the database budget.
- Recovery and failover meet documented RTO/RPO.

No throughput or latency result is asserted by this repository until the benchmark is run in a named environment.
