# Phase 19 — Advanced reliability and enterprise resilience

## 1. Resilience primitives

`resilience.py` provides a dependency-free teaching implementation of:
- bounded retries with exponential backoff and jitter;
- a count-based circuit breaker with CLOSED, OPEN and HALF_OPEN states;
- a non-queuing concurrency bulkhead;
- a process-local token bucket rate limiter.

Run unit tests:

```bash
pytest -q test_resilience.py
```

Use separate circuit breakers and bulkheads per downstream dependency (for example, policy retrieval, MCP tools, model inference, PostgreSQL). Do not wrap non-idempotent business actions in blind retries. Retry only classified transient failures, and use stable idempotency keys when repeating a request could cause a side effect. In production, prefer a maintained resilience library such as Resilience4j for Java services, with metrics and configuration management. Its documented modules include circuit breaker, retry, rate limiter, bulkhead and time limiter. <https://resilience4j.readme.io/docs/getting-started>

These Python primitives are instructional, not a production library: breaker state and token buckets are process-local, there is no distributed coordination, no rolling-window metrics, and no built-in telemetry integration. The bulkhead rejects immediately rather than maintaining a queue.

## 2. DLQ triage and redrive

`dlq_redrive.py` defaults to dry-run. It requires an explicit target topic, group ID and maximum record count. To preview:

```bash
python dlq_redrive.py --target-topic ai.order.intelligence-replay \
  --group-id phase19-dlq-review-001 --max-records 10
```

Only after manual inspection and approval, execute against a dedicated replay topic:

```bash
python dlq_redrive.py --target-topic ai.order.intelligence-replay \
  --group-id phase19-dlq-replay-001 --max-records 10 \
  --rate-per-second 1 --execute
```

The tool replays only valid JSON rawPayload values and commits each DLQ offset only after the target publish is acknowledged. It does not restore the original Kafka key, partition, timestamp, or headers; an explicit --key can be supplied. A new consumer group may read the DLQ from its earliest retained offset, so use a unique reviewed group and a low cap. Replayed events may be duplicates. Downstream consumers must enforce event-ID/inbox idempotency. Do not redrive directly into a production action topic.

## 3. Priority and workload isolation

Use separate topics and consumer groups for urgent operational events, standard events, bulk/backfill, and DLQ replay. Define priority by business impact and age, not arbitrary payload fields. Keep a reserved consumer and database concurrency budget for critical work. Avoid starvation by setting maximum wait age and a fair-share policy. Kafka ordering is per partition; splitting priority topics changes global ordering guarantees and requires explicit reconciliation.

## 4. Chaos and fault-injection exercise

Use a disposable namespace and synthetic data only. Do not inject faults into production without an approved game day.

| Scenario | Injection | Expected control | Evidence |
|---|---|---|---|
| Model endpoint timeout | Stub or proxy delays response | timeout, retry budget, breaker | trace + bounded retries |
| MCP tool unavailable | stop local mock tool | tool-specific breaker/bulkhead | fallback or pending state |
| PostgreSQL unavailable | stop lab DB | consumer pause/backpressure | lag grows without offset loss |
| Kafka broker interruption | stop one disposable broker | producer retry, ISR/leader recovery | no acknowledged event lost |
| Slow consumer | add controlled processing delay | lag alert and scaling | bounded backlog |
| DLQ replay duplicate | replay same event twice | inbox/idempotency | one business effect |
| Approval event replay | republish same decision ID | decision uniqueness | no second approval/action |

For every exercise, record baseline, blast radius, injection duration, expected outcome, observed outcome, recovery time, data reconciliation, and owner. A test is not passed merely because a pod restarts.

## 5. Production adoption checklist

- Establish retryable vs. permanent error taxonomy per dependency.
- Bound total retry time within the end-to-end deadline; avoid retry multiplication across layers.
- Use exponential backoff with jitter and a retry budget.
- Define breaker thresholds and half-open probes from measured dependency behavior.
- Keep bulkhead capacity below downstream quotas and DB pool budgets.
- Expose breaker state, rejected calls, retries, timeouts, rate-limit rejects and DLQ age as bounded-cardinality metrics.
- Require approval, audit, idempotency and reconciliation for replayed business events.
- Define ownership and expiry for DLQ records; encrypt and apply retention controls to raw payloads.
- Run chaos exercises and restore drills regularly; publish RTO/RPO evidence.
