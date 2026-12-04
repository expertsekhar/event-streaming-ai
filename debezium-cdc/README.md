# Lab: Change Data Capture with PostgreSQL, Debezium, and Kafka

This lab captures committed changes to a PostgreSQL `orders` table and publishes Debezium change-event envelopes to Kafka through Kafka Connect.

## Architecture

```mermaid
flowchart LR
    A[Application SQL] --> P[(PostgreSQL orders)]
    P -->|WAL logical decoding| D[Debezium PostgreSQL connector]
    D --> KC[Kafka Connect REST worker]
    KC --> T[(enterprise.public.orders)]
    T --> C[Kafka consumer / stream processor]
```

## Prerequisites

- Docker Engine and Docker Compose v2
- curl
- Git

The local environment is intended for learning only. It uses single-node Kafka, plaintext listeners, and demonstration credentials.

## 1. Start the stack

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml up -d
docker compose -f docker/kafka/docker-compose.yml ps
```

The stack exposes:
- Kafka host listener: `localhost:9092`
- PostgreSQL: `localhost:5432`
- Kafka Connect REST API: `http://localhost:8083`

The Kafka broker has separate internal and host listeners. Kafka Connect uses `kafka:29092`; host tools use `localhost:9092`.

Wait until Kafka, PostgreSQL, and Connect are healthy:

```bash
curl --fail http://localhost:8083/
docker exec esai-postgres pg_isready -U app -d orders
```

## 2. Inspect the source database

```bash
docker exec -it esai-postgres psql -U app -d orders
```

Inside psql:

```sql
SELECT * FROM public.orders ORDER BY id;
SHOW wal_level;
```

The WAL level must be `logical`. The Compose environment initializes the database and seed rows on the first volume creation.

## 3. Register the Debezium connector

From the repository root:

```bash
bash debezium-cdc/scripts/register-connector.sh
```

Or use curl directly:

```bash
curl --fail -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  --data @debezium-cdc/connectors/postgres-orders.json
```

Check connector and task status:

```bash
curl --fail http://localhost:8083/connectors/orders-postgres-connector/status
```

A successful connector has state `RUNNING` for both connector and task. If registration reports that the connector already exists, inspect it with GET rather than posting it again.

## 4. Read the change-event topic

The connector topic prefix is `enterprise`; the topic for `public.orders` is:

`enterprise.public.orders`

Read events from the beginning:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic enterprise.public.orders \
  --from-beginning
```

The converter is configured to emit JSON without embedded Connect schemas. A Debezium event typically includes:
- `before`: row state before the operation (null for inserts)
- `after`: row state after the operation (null for deletes)
- `source`: database, schema, table, and log-position metadata
- `op`: operation code (`c` create, `u` update, `d` delete, `r` snapshot read)
- `ts_ms`: connector event timestamp

Exact envelope fields can vary with connector version and configuration.

## 5. Generate insert, update, and delete events

In a second terminal, execute:

```bash
docker exec -i esai-postgres psql -U app -d orders < debezium-cdc/scripts/insert-order.sql
```

Observe the topic consumer. You should see events for create, update, and delete operations. The delete event has a non-null `before` and null `after`; this lab disables separate Kafka tombstone records.

## 6. Explore the connector API

List connectors:

```bash
curl --fail http://localhost:8083/connectors
```

Inspect connector configuration:

```bash
curl --fail http://localhost:8083/connectors/orders-postgres-connector/config
```

Pause, resume, or delete the connector:

```bash
curl -X PUT http://localhost:8083/connectors/orders-postgres-connector/pause
curl -X PUT http://localhost:8083/connectors/orders-postgres-connector/resume
curl -X DELETE http://localhost:8083/connectors/orders-postgres-connector
```

Deleting the connector does not delete the PostgreSQL database or Kafka topics.

## 7. Experiments

1. Add a second table and extend `table.include.list`.
2. Change `snapshot.mode` and compare initial snapshot behavior with streaming-only capture.
3. Update the same order several times and inspect `before` and `after`.
4. Add a consumer that materializes the latest order state into another database.
5. Test connector restart and verify that it resumes from stored offsets.
6. Explore primary-key changes and how they affect Kafka record keys.
7. Compare Debezium's logical-decoding event stream with application-level dual writes.

## Important design considerations

- **Initial snapshot:** `snapshot.mode=initial` reads existing rows and then streams subsequent changes. Snapshot events use operation code `r`.
- **At-least-once behavior:** consumers must be prepared for duplicate delivery and should use stable keys/positions and idempotent writes.
- **Ordering:** changes for a given primary key are routed using the connector's key. Ordering is partition-scoped, not global across the topic.
- **Schema evolution:** production deployments need a schema compatibility policy and a deliberate strategy for DDL changes.
- **Replication slots:** monitor slot retention and WAL growth. A stalled connector can cause PostgreSQL disk pressure.
- **Security:** the lab uses demonstration credentials and plaintext listeners. Production requires authentication, TLS, least-privilege database roles, secret storage, and network controls.
- **High availability:** this local stack uses one Kafka broker and one Connect worker. It is not a production topology.
- **Database initialization:** SQL in `docker-entrypoint-initdb.d` runs only when the PostgreSQL data volume is first created. Resetting it with `docker compose down -v` is destructive.

## Troubleshooting

- Connector is `FAILED`: inspect `curl http://localhost:8083/connectors/orders-postgres-connector/status` and Connect logs using `docker logs esai-connect`.
- PostgreSQL connection fails: verify `docker exec esai-postgres pg_isready -U app -d orders`.
- No events appear: confirm `wal_level=logical`, connector task state, table allow-list, and topic name.
- Topic creation fails: verify the Kafka broker is healthy and Connect can reach its internal listener at `kafka:29092`.
- Re-running registration: use GET on the existing connector; do not POST duplicate connector names.

## Chapter alignment

Supports the book's Change Data Capture, Building Real-Time Data Pipelines, Kafka Connect, and Enterprise Integration chapters.
