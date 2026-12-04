# Phase 15 — PostgreSQL Outbox Relay

The relay publishes committed PostgreSQL outbox rows to Kafka with leased multi-worker claiming, bounded exponential retry, and dead-letter archival.

## Apply migration and install

```bash
export DATABASE_URL='postgresql://user:password@localhost:5432/event_streaming_ai'
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/002_outbox_relay.sql
python -m pip install "psycopg[binary]>=3.2,<4" "confluent-kafka>=2.8,<3" pytest
```

Run commands from `capstone-projects/enterprise-intelligence-operations-center`.

## Start relay

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export OUTBOX_BATCH_SIZE=50
export OUTBOX_LEASE_SECONDS=60
python outbox_relay.py
```

Run multiple relay processes with distinct `OUTBOX_RELAY_ID` values. PostgreSQL `FOR UPDATE SKIP LOCKED` and a lease prevent workers from claiming the same live row. A worker that dies releases its rows when the lease expires.

## Retry and dead-letter behavior

Failures increment attempts and use bounded exponential backoff. After `max_attempts`, the event is copied to `event_outbox_dead_letters` and the source row is parked. Operations should alert on dead-letter growth and provide a controlled replay process with the original event ID.

## Consumer deduplication

Use `postgres_consumer.record_once(consumer_name, event_id)` inside the same database transaction as the consumer's business update. If it returns false, skip the duplicate. The inbox insert and business update must share one transaction. For non-PostgreSQL side effects, use the target system's idempotency API or a separate durable workflow.

## Delivery guarantees

- Kafka producer idempotence reduces duplicates caused by internal producer retries within a producer session; it does not make PostgreSQL and Kafka one transaction.
- If Kafka acknowledges an event and the relay crashes before updating `published_at`, the event will be published again after lease expiry.
- Therefore the outbox relay is at-least-once. Consumers must deduplicate by stable event ID.
- The relay's lease is longer than the default delivery timeout in the sample. For large payloads or slow brokers, tune both with an explicit safety margin and heartbeat/lease renewal.
- The implementation flushes each record synchronously for clarity, not maximum throughput. Production should use bounded batches, delivery callbacks, lease renewal, graceful shutdown, and metrics.

Kafka producer idempotence requires compatible settings such as acknowledgements from all in-sync replicas; it does not eliminate application-level resend duplicates across sessions. See the [Kafka producer configuration](https://kafka.apache.org/39/configuration/producer-configs/) and [Kafka delivery semantics](https://kafka.apache.org/40/design/design/).

## Tests

Set `TEST_POSTGRES_DSN` and `DATABASE_URL` to a disposable PostgreSQL database, apply migration 001 and 002, then run:

```bash
pytest -q test_outbox_relay.py
```

Tests are opt-in and have not been run in the repository environment. Do not point tests at production data.
