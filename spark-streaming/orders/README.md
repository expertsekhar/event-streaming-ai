# Spark Structured Streaming: Kafka Order Analytics

This Java 17 lab consumes the repository's order event JSON from Kafka, parses the nested event payload, assigns event time, applies a watermark, calculates one-minute customer-level aggregates, and writes completed windows to a Kafka output topic.

## Architecture

```mermaid
flowchart LR
    A[orders.events] --> B[Spark Kafka source]
    B --> C[JSON parsing and validation]
    C --> D[Event-time watermark]
    D --> E[One-minute customer windows]
    E --> F[Append-mode metrics]
    F --> G[spark.customer.order.metrics]
    H[Checkpoint location] -. recovery .-> E
```

## Prerequisites

- Docker Engine and Docker Compose v2
- Java 17
- Maven 3.8+
- The repository's Kafka environment

## 1. Start Kafka and create the output topic

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml up -d
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.events --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic spark.customer.order.metrics --partitions 3 --replication-factor 1
```

## 2. Build and run

```bash
cd spark-streaming/orders
mvn clean package
mvn exec:java
```

The default local settings are:
- Kafka bootstrap servers: `localhost:9092`
- Input topic: `orders.events`
- Output topic: `spark.customer.order.metrics`
- Checkpoint: `./.checkpoints/orders`
- Spark master: `local[*]`

Override settings with environment variables:

| Variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `KAFKA_INPUT_TOPIC` | `orders.events` |
| `KAFKA_OUTPUT_TOPIC` | `spark.customer.order.metrics` |
| `SPARK_CHECKPOINT_LOCATION` | `./.checkpoints/orders` |
| `SPARK_MASTER` | `local[*]` |
| `SPARK_SHUFFLE_PARTITIONS` | `3` |
| `SPARK_LOG_LEVEL` | `WARN` |

## 3. Produce sample orders

In a second terminal, run the Python producer:

```bash
cd kafka/python
python -m event_app.producer --count 20
```

The producer sends order events with ISO-8601 UTC event timestamps. Spark uses the event's top-level `time` property for event-time processing.

## 4. Inspect output

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic spark.customer.order.metrics \
  --from-beginning \
  --property print.key=true
```

The output key is the customer ID. The value is JSON containing window start/end, customer ID, currency, order count, and total revenue.

## 5. Event-time semantics

- A one-minute tumbling window groups events by customer and currency.
- The 10-second watermark allows bounded out-of-order arrival.
- Append mode emits a final aggregate after Spark considers the window complete.
- Very late records beyond the watermark may be dropped from the aggregation.
- A window may not emit immediately: it waits for newer event timestamps to advance the watermark.

For a meaningful local test, publish events spanning multiple event-time minutes, not only events created within a few seconds.

## 6. Checkpointing and recovery

Structured Streaming checkpoints store query progress and state metadata. Keep the checkpoint location stable across restarts of the same logical query. Do not delete or reuse a checkpoint directory for a different query definition.

The local default is a filesystem path and is suitable only for a single-machine exercise. Production deployments should use durable, fault-tolerant storage accessible to the Spark driver and executors, such as an appropriately configured cloud object store or distributed filesystem.

The Kafka sink uses Spark's Kafka integration. Do not assume end-to-end exactly-once business effects from checkpointing alone: downstream consumers should be idempotent, and the output design should account for retries and duplicate records.

## 7. Exercises

1. Change the tumbling window to five minutes.
2. Compare tumbling windows with sliding windows.
3. Add a second streaming source and implement a stream-stream join.
4. Add a late-event side output using a separate query design.
5. Compare append, update, and complete output modes using a console sink.
6. Persist aggregates to a Delta Lake table in the next repository module.
7. Add a quarantine path for malformed JSON and invalid amounts.
8. Compare Spark's watermark behavior with the Flink lab.

## Important lab boundaries

- The input schema matches the sample event producer in `kafka/python`; it is not a general-purpose schema registry integration.
- This first version filters malformed or incomplete events rather than publishing them to a dead-letter topic.
- Amounts are aggregated only within currency groups. Do not add amounts across different currencies without conversion.
- The checkpoint directory is local by default.
- This is a learning example, not a production deployment blueprint. Tune executor resources, shuffle partitions, Kafka parallelism, checkpoint storage, and monitoring for the target environment.
- The Maven build and live Spark/Kafka execution should be validated in your environment before treating the module as runtime-tested.

## Chapter alignment

Supports Spark Structured Streaming, real-time data pipelines, advanced stream processing, streaming lakehouse, and intelligent enterprise platform chapters.
