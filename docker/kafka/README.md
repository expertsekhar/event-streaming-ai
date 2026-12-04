# Local Kafka Environment

This folder provides a single-node Apache Kafka environment using KRaft mode. It is intended for local development and learning, not production deployment.

## Requirements

- Docker Engine
- Docker Compose v2

## Start Kafka

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml up -d
docker compose -f docker/kafka/docker-compose.yml ps
```

Kafka is exposed to host applications at `localhost:9092`.

## Create the learning topic

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic orders.events \
  --partitions 3 \
  --replication-factor 1
```

List topics:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

Describe the topic:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic orders.events
```

## Stop

```bash
docker compose -f docker/kafka/docker-compose.yml down
```

Remove the local Kafka data volume as well (destructive):

```bash
docker compose -f docker/kafka/docker-compose.yml down -v
```

## Important notes

- One broker and replication factor one do not provide high availability.
- PLAINTEXT is used for local learning only. Do not expose this listener to untrusted networks.
- The named volume persists data between restarts.
- The host listener is advertised as `localhost:9092`; this is suitable for applications running on the same host. Containerized clients need a separately configured internal listener in a multi-service compose setup.
