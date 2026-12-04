# Phase 27 — Broker-backed integration validation

This phase adds an integration test that uses a real Kafka broker and PostgreSQL database. It verifies:

1. A PostgreSQL outbox row is claimed and published through the Kafka producer.
2. The outbox row is marked published only after the producer delivery callback is acknowledged.
3. A consumer receives the event from Kafka.
4. A second delivery of the same event ID does not repeat the database business effect when the inbox insert and business update share one PostgreSQL transaction.

## Run locally

Start the local platform dependencies and apply the schema:

```bash
docker compose --env-file docker/enterprise-platform/.env.example \
  -f docker/enterprise-platform/compose.yaml up -d kafka postgres
docker compose --env-file docker/enterprise-platform/.env.example \
  -f docker/enterprise-platform/compose.yaml run --rm migrate
```

From the repository root:

```bash
python -m pip install -r capstone-projects/enterprise-intelligence-operations-center/requirements.txt
python -m pip install -r capstone-projects/enterprise-intelligence-operations-center/postgres/requirements.txt
export TEST_POSTGRES_DSN='postgresql://app:local-only-change-me@localhost:5432/event_streaming_ai'
export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'
python -m pytest -q capstone-projects/enterprise-intelligence-operations-center/integration/test_phase27_broker_postgres.py
```

Use only a disposable database: the test applies the repository migrations and creates a small test-effects table. Unique topic names, consumer groups, event IDs and effect keys isolate test runs.

## What this test does not prove

- It does not test Kafka cluster failover, multi-broker replication, PostgreSQL HA/failover, or production network/security configuration.
- The duplicate is intentionally republished to simulate the delivery/acknowledgement crash window; it does not kill a process at the exact instruction boundary.
- The action remains a synthetic database effect; no ERP, payment, inventory or fulfillment system is called.
- The test is an integration smoke test, not a throughput benchmark or a formal exactly-once guarantee across Kafka and PostgreSQL.

Kafka producer callbacks and flush behavior are described in the [Confluent Python client documentation](https://docs.confluent.io/kafka-clients/python/current/overview.html). Kafka and PostgreSQL do not share a distributed transaction here; the durable inbox pattern makes the database effect idempotent.
