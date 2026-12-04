# Lab: Kafka Producer and Consumer with Python

This lab complements the Kafka architecture and producer/consumer chapters. It publishes an illustrative `OrderCreated` event and consumes it using a Kafka consumer group.

## Architecture

```mermaid
flowchart LR
    P[Python producer] -->|key + JSON event| K[Kafka topic: orders.events]
    K --> C[Python consumer]
    C --> O[Console output]
```

## Prerequisites

- Python 3.11+
- Docker Engine and Docker Compose v2
- The local Kafka environment in [docker/kafka](../../docker/kafka/README.md)

## 1. Start Kafka and create the topic

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml up -d
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic orders.events \
  --partitions 3 --replication-factor 1
```

## 2. Install Python dependencies

```bash
cd kafka/python
python -m venv .venv
```

Activate the environment:

- macOS/Linux: `source .venv/bin/activate`
- Windows PowerShell: `.venv\Scripts\Activate.ps1`

Then:

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

## 3. Run unit tests

```bash
PYTHONPATH=. pytest -q
```

PowerShell:

```powershell
$env:PYTHONPATH = "."
pytest -q
```

## 4. Start the consumer

In terminal 1:

```bash
python -m event_app.consumer
```

## 5. Publish events

In terminal 2, from `kafka/python` with the virtual environment active:

```bash
python -m event_app.producer --count 5
```

The producer reports broker acknowledgements. The consumer prints the event envelope, topic, partition, offset, and key.

## Representative output

Producer output will resemble the following (partition and offset values depend on the local broker state):

```text
DELIVERED topic=orders.events partition=1 offset=0 key=ORD-...-001
DELIVERED topic=orders.events partition=2 offset=0 key=ORD-...-002
```

The consumer prints a JSON record containing the Kafka metadata and the decoded event envelope. UUIDs, timestamps, partitions, offsets, and generated order identifiers will differ on each run.

## Configuration

The application defaults to:

- Bootstrap server: `localhost:9092`
- Topic: `orders.events`
- Consumer group: `order-event-demo`

Override them with environment variables:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_TOPIC=orders.events
export KAFKA_CONSUMER_GROUP=order-event-demo
```

PowerShell uses `$env:VARIABLE = "value"`.

## Learning notes

- The order ID is used as the Kafka record key. This makes records for the same order route to the same partition under the default partitioner.
- The producer enables idempotence and uses `acks=all`. This improves producer retry safety but does not make the entire application exactly-once.
- The consumer disables automatic offset commits and commits after parsing and printing the event. A production consumer should commit only after its business processing is durably complete.
- A crash between processing and committing can cause redelivery. Design handlers to be idempotent.
- This is a local single-broker exercise, not a highly available deployment.

## Cleanup

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml down
```

To also delete local Kafka data, use `down -v`.
