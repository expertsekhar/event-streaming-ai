# Lab: Kafka Streams — Real-Time Order Analytics

This Java 17 lab consumes `OrderCreated` events from Kafka, groups them by customer, calculates one-minute event-time windows, and publishes order-count and revenue metrics.

## Architecture

```mermaid
flowchart LR
    P[Python order producer] --> T[(orders.events)]
    T --> S[Kafka Streams application]
    S --> G[Group by customer]
    G --> W[1-minute event-time window]
    W --> A[Count and revenue aggregate]
    A --> O[(customer.order.metrics)]
    O --> C[Console consumer / dashboard]
```

## Prerequisites

- Java 17+
- Maven 3.9+
- Docker Engine and Docker Compose v2
- Local Kafka broker from [docker/kafka](../../docker/kafka/README.md)
- Python producer from [kafka/python](../python/README.md)

## 1. Start Kafka and create topics

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml up -d

docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.events --partitions 3 --replication-factor 1

docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic customer.order.metrics --partitions 3 --replication-factor 1
```

## 2. Build and run the Streams application

```bash
cd kafka/streams
mvn clean package
mvn exec:java
```

The application defaults to `localhost:9092`, reads `orders.events`, and writes `customer.order.metrics`.

Override settings with environment variables:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_INPUT_TOPIC=orders.events
export KAFKA_OUTPUT_TOPIC=customer.order.metrics
```

PowerShell:

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
$env:KAFKA_INPUT_TOPIC = "orders.events"
$env:KAFKA_OUTPUT_TOPIC = "customer.order.metrics"
```

## 3. Publish sample orders

In another terminal:

```bash
cd kafka/python
python -m event_app.producer --count 20
```

The producer uses order ID as its key. The Streams topology re-keys events by customer ID before aggregation.

## 4. Inspect the output

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic customer.order.metrics --from-beginning --property print.key=true
```

Example output shape (values and window boundaries vary):

```text
CUST-1001    {"customerId":"CUST-1001","windowStart":"...","windowEnd":"...","metrics":{"orderCount":2,"revenue":"...","currency":"INR"}}
```

Kafka Streams emits updated aggregate results as more records arrive in a window. The output topic is therefore a changelog-like stream of successive aggregate snapshots, not one final row per window.

## 5. Experiments

1. Change the window from one minute to five minutes and compare output frequency.
2. Change the grouping key from customer ID to order ID and explain the analytical difference.
3. Publish orders for one customer and observe how the aggregate changes.
4. Stop and restart the Streams application. Inspect its local state directory and observe restoration behavior.
5. Change the grace period and discuss how late-arriving events are treated.
6. Increase the input topic partitions and reason about parallelism and key distribution.

## Design notes and limitations

- The example uses **at-least-once** processing. It does not claim end-to-end exactly-once behavior.
- Aggregation is based on Kafka record timestamps. The producer event's JSON `time` field is not automatically used as the Kafka record timestamp.
- The sample assumes INR amounts so that one customer aggregate does not mix currencies. A production design should group by both customer and currency or normalize amounts using a governed exchange-rate source.
- Malformed records currently fail the task rather than being sent to a quarantine topic. Add a deserialization/validation side path before production use.
- State stores use Kafka Streams local state and changelog topics. Production deployments need durable storage, replication, capacity planning, and operational monitoring.
- This is a single-broker learning environment. It is not a highly available Kafka deployment.

## Troubleshooting

- Confirm the broker is healthy: `docker ps`.
- Confirm both topics exist with `kafka-topics.sh --list`.
- Check Java and Maven: `java -version`, `mvn -version`.
- If the application has already processed old records, use a new `application.id` for a clean demonstration rather than deleting Kafka data.
- If Maven cannot resolve dependencies, verify network access to Maven Central and retry the build.

## Chapter alignment

Supports the book's Kafka Streams and Connect, advanced stream-processing patterns, and real-time BI chapters.
