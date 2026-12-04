# Enterprise Intelligence Operations Center

This capstone connects the earlier Kafka and AI labs into an event-driven enterprise operations workflow. It consumes AI intelligence events, coordinates bounded specialist functions, creates operational cases, and routes invalid messages to a dead-letter topic.

The capstone uses deterministic Python functions to represent supervisor, risk, and operations roles. It does not yet use LangGraph, an LLM, MCP tools, or a production workflow engine. Those are extension points, not capabilities to assume are already implemented.

## Reference architecture

```mermaid
flowchart TB
    subgraph Sources[Enterprise event sources]
      A[ERP and order services]
      B[PostgreSQL and Debezium CDC]
      C[Customer and logistics systems]
    end
    A --> K[Kafka event backbone]
    B --> K
    C --> K
    K --> S[Stream processing: Flink and Spark]
    S --> L[Delta Lake: Bronze / Silver / Gold]
    K --> I[Order intelligence agent]
    I --> T[ai.order.intelligence]
    T --> O[Operations supervisor]
    O --> R[Risk specialist]
    O --> W[Operations specialist]
    R --> O
    W --> O
    O --> P{Approval required?}
    P -->|Yes| H[Human review queue]
    P -->|No| C1[Recommended standard queue]
    H --> E[enterprise.ops.cases]
    C1 --> E
    O --> D[enterprise.ops.dlq]
    E --> A1[Authorized downstream workflow]
    A1 -. approval and authorization enforced separately .-> X[Action service]
    X --> K
    O --> AU[Audit / monitoring integration point]
```

## Implemented scope

- Consumes `ai.order.intelligence`.
- Validates required event fields and classification.
- Coordinates deterministic risk and operations specialist functions.
- Produces a stable case identifier derived from the source event ID.
- Routes high-value orders to a human-review queue.
- Emits case recommendations to `enterprise.ops.cases`.
- Routes malformed records to `enterprise.ops.dlq`.
- Commits the source offset only after successful output delivery.
- Includes unit tests for standard and high-value case routing.

## 1. Start Kafka and create topics

From the repository root:

```bash
docker compose -f docker/kafka/docker-compose.yml up -d
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic ai.order.intelligence --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic enterprise.ops.cases --partitions 3 --replication-factor 1
docker exec esai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic enterprise.ops.dlq --partitions 3 --replication-factor 1
```

## 2. Install and test

```bash
cd capstone-projects/enterprise-intelligence-operations-center
python -m venv .venv
```

Activate the environment:

- Windows PowerShell: `.venv\\Scripts\\Activate.ps1`
- macOS/Linux: `source .venv/bin/activate`

Install and test:

```bash
pip install -r requirements.txt
pytest -q
```

## 3. Run the complete event chain

Start the Phase 8 intelligence agent in terminal 1:

```bash
cd real-time-ai/order-intelligence
python agent.py
```

Start the operations center in terminal 2:

```bash
cd capstone-projects/enterprise-intelligence-operations-center
python ops_center.py
```

Publish orders from terminal 3:

```bash
cd kafka/python
python -m event_app.producer --count 10
```

Inspect cases:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic enterprise.ops.cases \
  --from-beginning
```

Inspect invalid records:

```bash
docker exec esai-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic enterprise.ops.dlq \
  --from-beginning
```

## 4. Event flow and policy boundary

1. The order producer publishes an `OrderCreated` event.
2. The Phase 8 agent classifies the event and emits an intelligence event.
3. The operations supervisor validates the intelligence event.
4. The risk specialist evaluates the existing risk classification and approval flag.
5. The operations specialist recommends a queue and next step.
6. The supervisor publishes a case event.
7. A downstream human review or workflow service may evaluate the case.

The capstone does not approve, reject, fulfill, cancel, or otherwise mutate an order. A downstream action service must independently authenticate the actor, authorize the operation, validate current business state, enforce idempotency, and publish a result event.

## 5. Reliability and production boundaries

- Kafka producer idempotence does not make the full consume-process-publish-commit sequence atomic.
- A crash after publishing a case but before committing the input offset may produce the same case again. Downstream consumers should deduplicate by stable case ID.
- This teaching example uses deterministic specialist functions, not independent autonomous agents.
- The printed output is not a durable audit ledger. Production audit events should be persisted in a controlled, access-restricted store.
- Configure topic replication, retention, ACLs, TLS, quotas, and monitoring for the target environment.
- Add bounded retry, backoff, poison-message controls, schema validation, and replay procedures before production use.
- Protect customer identifiers and order data with data minimization, access controls, retention limits, and applicable privacy requirements.
- Use distributed tracing to propagate correlation and causation IDs from source event through agent run, case, approval, and action result.

## 6. Suggested production extensions

1. Replace deterministic supervisor orchestration with LangGraph while retaining explicit state transitions and policy checks.
2. Add RAG over authorized policy, product, logistics, and customer knowledge sources.
3. Expose narrowly scoped MCP tools with authentication, authorization, input schemas, timeouts, and audit logging.
4. Introduce a dedicated human-approval service and an `enterprise.ops.approvals` event contract.
5. Add durable audit persistence and trace correlation.
6. Add model evaluation, prompt/version tracking, inference budgets, and fallback behavior.
7. Add Flink anomaly signals and Delta Lake historical context.
8. Deploy services independently with Kubernetes, secrets management, health checks, autoscaling, and SLOs.

## Chapter alignment

Supports Event-Driven AI Agents, Multi-Agent Systems and Streaming Events, Real-Time BI and AI Copilots, Security/Governance/Observability, and the end-to-end intelligent enterprise platform.
