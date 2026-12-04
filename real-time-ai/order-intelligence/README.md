# Event-Triggered Order Intelligence Agent

This lab consumes `OrderCreated` events from Kafka, evaluates a transparent baseline policy, and publishes an intelligence recommendation to another Kafka topic.

It is the first practical EDAA exercise in this repository: an event triggers a bounded agent workflow, the workflow evaluates context and policy, and its recommendation is emitted as a new event.

## Architecture

```mermaid
flowchart LR
    A[orders.events] --> B[Kafka consumer]
    B --> C[Event validation]
    C --> D[Order intelligence agent]
    D --> E{Policy gate}
    E -->|Standard| F[Recommend standard workflow]
    E -->|High value| G[Require human approval]
    F --> H[ai.order.intelligence]
    G --> H
    H --> I[Downstream review or workflow]
    G -. never auto-executes .-> J[No direct business action]
```

## What this lab does

- Consumes the repository's CloudEvents-inspired order envelope.
- Validates event identity, order and customer identifiers, currency, and positive decimal amount.
- Classifies orders using a configurable high-value threshold.
- Emits a new intelligence event with source event ID, signals, recommendation, and approval requirement.
- Uses an idempotent Kafka producer configuration and commits the input offset only after output delivery callback success.
- Keeps business execution outside the agent: every recommendation has `actionExecuted=false`.

The baseline is deterministic rule-based intelligence. It is not a trained anomaly detector, an LLM, or a production autonomous agent. This creates a reproducible foundation before introducing model inference and agent frameworks.

## Prerequisites

- The repository Kafka Docker environment
- Python 3.10+
- Access to the repository

## 1. Start Kafka and create the output topic

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml up -d
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders.events --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic ai.order.intelligence --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic ai.order.intelligence.dlq --partitions 3 --replication-factor 1
```

## 2. Install dependencies

```bash
cd real-time-ai/order-intelligence
python -m venv .venv
```

Activate the environment:

- Windows PowerShell: `.venv\\Scripts\\Activate.ps1`
- macOS/Linux: `source .venv/bin/activate`

Then:

```bash
pip install -r requirements.txt
cp .env.example .env
```

The sample does not require an LLM API key. The `.env` file is for local configuration only and must not be committed.

## 3. Run the agent

```bash
python agent.py
```

Environment variables:

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker |
| `KAFKA_INPUT_TOPIC` | `orders.events` | Source topic |
| `KAFKA_OUTPUT_TOPIC` | `ai.order.intelligence` | Intelligence output |
| `KAFKA_DLQ_TOPIC` | `ai.order.intelligence.dlq` | Invalid-event dead-letter topic |
| `KAFKA_GROUP_ID` | `event-streaming-ai-intelligence-v1` | Consumer group |
| `HIGH_VALUE_THRESHOLD` | `10000` | High-value policy threshold |

## 4. Publish test orders

In another terminal:

```bash
cd kafka/python
python -m event_app.producer --count 10
```

The producer's sample values increase with the event index. Inspect the intelligence output:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic ai.order.intelligence \
  --from-beginning
```

Expected output fields include `classification`, `signals`, `recommendation`, `requiresHumanApproval`, and `actionExecuted`.

## 5. Run unit tests

```bash
pytest -q
```

The tests exercise standard classification, high-value approval requirements, malformed amounts, and required identifiers. They do not require a running Kafka broker.

## 6. Policy and safety boundary

This agent is advisory. It does not approve, reject, cancel, release, or fulfill orders. High-value orders are explicitly marked for human review. A downstream service must authenticate the reviewer, enforce role-based authorization, record the decision, and emit a separate approval event before any consequential action.

Never treat an LLM-generated explanation as authorization. Model output must be validated against deterministic policy and business constraints.

## 7. Reliability boundaries

- Kafka producer idempotence reduces duplicates from producer retries within Kafka's guarantees; it does not create an end-to-end transaction across output publication and consumer offset commit.
- A crash after output delivery but before source offset commit can result in the same recommendation being emitted again. Consumers should deduplicate using the intelligence event ID or source event ID.
- Invalid events are routed to the configured DLQ before the source offset is committed. If DLQ publication fails, the source offset remains uncommitted. Monitor DLQ growth and provide a controlled remediation and replay process.
- The sample processes one message at a time and flushes the producer for clarity, not throughput.
- Scale consumer instances according to source partition count and downstream capacity.

## 8. Exercises

1. Add a dead-letter topic and bounded retry policy for invalid events.
2. Store per-customer baselines and calculate deviations from historical order behavior.
3. Add a model inference interface behind a feature flag and compare model results with deterministic policy.
4. Add an approval topic and a separate reviewer service; preserve the separation between recommendation and authorization.
5. Add tracing and metrics for event-to-decision latency, classification distribution, approval queue depth, and failure rate.
6. Add a RAG component that retrieves authorized customer, product, and policy context.
7. Introduce an agent orchestrator only after defining tool permissions, timeouts, budgets, and audit events.

## Chapter alignment

Supports Real-Time AI Architecture, Event-Driven AI Agents, AI-Powered Event Intelligence, Multi-Agent Systems and Streaming Events, and the EDAA reference architecture.
