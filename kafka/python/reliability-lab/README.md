# Lab: Kafka Reliability Engineering

This lab builds on the [Python producer/consumer lab](../README.md) and explores partitioning, consumer groups, manual offset commits, retry routing, dead-letter queues, and idempotent processing.

## Learning objectives

- Choose record keys to preserve per-entity ordering.
- Observe how partitions distribute records and consumer-group members.
- Explain at-most-once, at-least-once, and exactly-once processing boundaries.
- Route invalid records to a retry topic and then a dead-letter topic.
- Prevent duplicate business effects with an inbox/idempotency key.

## 1. Create the supporting topics

From the repository root:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.retry --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.dlq --partitions 3 --replication-factor 1
```

Inspect topic layout:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders.events
```

## 2. Partitioning experiment

The base producer uses `order_id` as the record key. Kafka's keyed partitioning normally maps the same key to the same partition for a given topic partition count and partitioner. This preserves order for that key within that topic, not global order across the topic.

Run the producer more than once and compare the reported partitions:

```bash
cd kafka/python
python -m event_app.producer --count 10
```

Try changing the key to `customer_id` in a local copy of `event_app/producer.py`. Discuss the trade-off:
- `order_id`: order-level ordering and distribution.
- `customer_id`: customer-level ordering, but potentially hot partitions for large customers.
- No key: partition distribution without an entity-ordering guarantee.

Changing the partition count can change key-to-partition mapping. Treat partition-count changes as a data-layout decision.

## 3. Consumer group experiment

Open two terminals and run the same consumer group:

```bash
python -m event_app.consumer
```

Publish a larger batch from a third terminal. Observe that each partition is assigned to at most one active consumer in the same group at a time. With three partitions, adding more than three consumers in the group will leave some consumers idle. Different group IDs receive independent views of the topic.

To reset the demonstration group for a replay, stop consumers and use:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group order-event-demo --describe
```

Avoid using offset-reset commands on a group with active consumers.

## 4. Retry and dead-letter routing

Start the router:

```bash
python -m event_app.retry_consumer
```

This consumer subscribes to both `orders.events` and `orders.retry`. Valid events are acknowledged by the example handler. Invalid payloads are forwarded to `orders.retry`; because the router also consumes that topic, failures are retried until their `x-attempt` header reaches the configured maximum, after which they are sent to `orders.dlq`.

For a controlled malformed-message test, use the Kafka console producer inside the broker container:

```bash
docker exec -it esai-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders.events
```

Type a malformed line such as `not-json` and press Enter. Inspect the retry and DLQ topics:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.retry --from-beginning --property print.headers=true
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.dlq --from-beginning --property print.headers=true
```

**Important limitation:** the exercise retries immediately; it does not implement delayed backoff, retry scheduling, or a distributed transaction between forwarding and source-offset commit. A production design should use bounded retry topics with backoff tiers (for example, 1 minute, 5 minutes, 30 minutes), poison-message isolation, alerting, retention policies, and a controlled replay workflow. A crash after forwarding but before committing the source offset can duplicate the forwarded record, so downstream processing must be idempotent.

## 5. Idempotent consumer

Run:

```bash
python -m event_app.idempotent_consumer
```

The SQLite inbox records each event ID in the same local transaction as the sample business-side write. If Kafka redelivers the event, the unique event ID prevents the business effect from being applied twice.

The SQLite file is local to the process working directory. Delete `orders-inbox.sqlite` only when you intentionally want to reset the lab.

## 6. Run automated tests

From `kafka/python`:

```bash
PYTHONPATH=. pytest -q
```

PowerShell:

```powershell
$env:PYTHONPATH = "."
pytest -q
```

## Delivery semantics: the practical distinction

| Semantics | Typical failure outcome | Design implication |
|---|---|---|
| At-most-once | A message may be lost | Commit before processing; rarely suitable for business-critical work |
| At-least-once | A message may be processed more than once | Commit after durable processing; make effects idempotent |
| Exactly-once | Defined transactional scope can avoid duplicate committed results | Requires explicit support and careful boundaries; does not make arbitrary external side effects exactly-once |

Kafka producer idempotence prevents duplicate log entries caused by producer retries within its supported producer session semantics. It does not deduplicate repeated business commands or atomically coordinate Kafka with an external database.

## Production design checklist

- Define the key and ordering boundary for every topic.
- Size partitions for throughput and expected consumer parallelism.
- Monitor consumer lag, rebalance frequency, retry volume, and DLQ growth.
- Set retention and compaction policies intentionally.
- Use schema validation and versioned event contracts.
- Make handlers idempotent using stable event IDs or business keys.
- Commit offsets only after durable processing.
- Use retry backoff and cap attempts; do not retry permanent validation failures forever.
- Alert on DLQ messages and document ownership, inspection, repair, and replay.
- Use TLS, authentication, ACLs, quotas, and secret management in production.
- Test broker, consumer, and downstream dependency failures.

## Further reading

See the book's chapters on Kafka producers and consumers, advanced stream-processing patterns, security, governance, observability, and operations.
