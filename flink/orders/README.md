# Apache Flink: Event-Time Order Intelligence

This Java 17 lab consumes the repository's CloudEvents-inspired `OrderCreated` JSON messages from Kafka, calculates one-minute customer aggregates using event time, and routes high-value orders to a separate alert topic.

## Architecture

```mermaid
flowchart LR
    A[orders.events] --> B[KafkaSource]
    B --> C[Event-time watermarks]
    C --> D[Validate and parse]
    D --> E[Customer keyed one-minute windows]
    E --> F[flink.customer.order.metrics]
    D --> G{Amount >= INR 10,000?}
    G -->|Yes| H[flink.order.alerts]
```

## Prerequisites

- Docker Engine and Compose v2
- Java 17
- Maven 3.8+
- The repository's Kafka stack

## 1. Start Kafka and create topics

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml up -d
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.events --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic flink.customer.order.metrics --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic flink.order.alerts --partitions 3 --replication-factor 1
```

The Flink job reads `orders.events`, matching the Python producer in `kafka/python`.

## 2. Build and run the job

```bash
cd flink/orders
mvn clean package
mvn exec:java
```

The job uses the local Flink execution environment and connects to Kafka at `localhost:9092`. Override settings with environment variables:

- `KAFKA_BOOTSTRAP_SERVERS`
- `KAFKA_INPUT_TOPIC`
- `KAFKA_METRICS_TOPIC`
- `KAFKA_ALERTS_TOPIC`
- `KAFKA_GROUP_ID`

## 3. Produce order events

In a second terminal, from the repository root:

```bash
cd kafka/python
python -m event_app.producer --count 20
```

The sample producer emits modest amounts. To exercise the high-value alert path, publish a valid event whose `data.amount` is at least `10000.00` and whose `time` is a valid ISO-8601 UTC timestamp.

## 4. Inspect output topics

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic flink.customer.order.metrics --from-beginning
```

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic flink.order.alerts --from-beginning
```

Customer metrics are emitted when the one-minute event-time window closes according to the watermark. Each output represents the aggregate for one customer and one window. Alert events are emitted immediately when the high-value threshold is met.

## 5. Event time, watermarks, and late data

- Event time is read from the top-level `time` property, not the Kafka broker ingestion timestamp.
- The watermark strategy allows up to 10 seconds of out-of-order arrival.
- A one-minute tumbling window groups events by customer.
- Events arriving after the window has been cleaned up are too late for this basic window and are not emitted to a late-event side output in this first lab.
- Invalid timestamps fail the source timestamp assignment; this is intentional to make the event contract requirement visible.

Experiment with delayed and out-of-order events. Compare event time with processing time and observe when window results appear.

## 6. Checkpointing and delivery semantics

The job enables 10-second checkpoints and retains externalized checkpoints on cancellation. The Kafka sinks are configured for **at-least-once** delivery. Checkpointing alone does not make an at-least-once sink exactly-once.

For production-grade exactly-once Kafka output, configure transactional Kafka sinks, unique transactional ID prefixes, a suitable Kafka transaction timeout, checkpoint storage, and downstream consumers with `isolation.level=read_committed`. Also deploy a durable Flink cluster with highly available JobManager, task slots, persistent checkpoint storage, monitoring, and recovery testing.

## 7. Important lab boundaries

- The sample treats all order amounts as one currency per customer window and rejects mixed currencies in the same aggregate. Do not sum INR and other currencies without conversion.
- The alert threshold is a fixed demonstration rule, not a fraud model or risk decision.
- This local job uses parallelism one for ease of learning.
- The example has no schema registry, dead-letter stream, or explicit malformed-event quarantine.
- The job and Maven build should be tested in your local environment before treating the lab as production-ready.

## Exercises

1. Change the tumbling window to five minutes.
2. Implement a sliding window and compare its output.
3. Add a side output for events arriving beyond allowed lateness.
4. Replace the fixed high-value threshold with a configurable rule.
5. Add keyed state to track a customer's rolling order velocity.
6. Add a restart strategy and persistent checkpoint storage.
7. Introduce a deliberate process failure and inspect recovery behavior.
8. Extend the job to consume Debezium CDC events from `enterprise.public.orders`.

## Chapter alignment

Supports the book's Apache Flink, advanced stream processing, real-time data pipelines, predictive intelligence, and intelligent enterprise platform chapters.
