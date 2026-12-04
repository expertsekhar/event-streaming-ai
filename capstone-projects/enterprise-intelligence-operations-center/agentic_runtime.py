"""Phase 16 integrated PostgreSQL-backed event-driven agentic runtime.

Run separate event and approval consumers. The action command is an explicit
operator step; approval alone never causes an automatic business action.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer
from langgraph_ops import build_graph, start_event, resume_event, thread_config
from observability import (
    EVENTS, PUBLISHES, WORKFLOW_SECONDS, APPROVAL_REQUESTS, ACTION_REQUESTS,
    DLQ_EVENTS, PROCESSING_ERRORS, start_metrics, configure_tracing, span,
    inject_trace_headers, extract_trace_context,
)
from time import perf_counter

from postgres_store import (
    DATABASE_URL, execute_simulated_action, postgres_langgraph_checkpointer,
    get_approval_event_id, PersistenceError,
)

BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "ai.order.intelligence")
PENDING_TOPIC = os.getenv("KAFKA_PENDING_TOPIC", "enterprise.ops.langgraph.pending-approval")
CASE_TOPIC = os.getenv("KAFKA_OUTPUT_TOPIC", "enterprise.ops.langgraph.cases")
APPROVAL_TOPIC = os.getenv("KAFKA_APPROVAL_TOPIC", "enterprise.ops.approvals")
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "enterprise.ops.agentic-runtime.dlq")


def kafka_producer() -> Producer:
    return Producer({
        "bootstrap.servers": BROKERS,
        "client.id": "event-streaming-ai-agentic-runtime",
        "enable.idempotence": True,
        "acks": "all",
    })


def publish(producer: Producer, topic: str, key: str, payload: dict[str, Any], parent_context=None) -> None:
    outcome = {"delivered": False, "error": None}

    def callback(error, _message):
        outcome["delivered"] = error is None
        outcome["error"] = str(error) if error else None

    category = "pending" if "pending" in topic else ("dlq" if "dlq" in topic else "cases")
    with span("messaging.publish", {"messaging.destination.name": category}, context=parent_context):
        producer.produce(
            topic,
            key=key.encode("utf-8"),
            value=json.dumps(payload, separators=(",", ":"), default=str).encode("utf-8"),
            on_delivery=callback,
            headers=inject_trace_headers(),
        )
    remaining = producer.flush(30)
    if remaining or not outcome["delivered"]:
        PUBLISHES.labels(category, "error").inc()
        raise RuntimeError(outcome["error"] or f"{remaining} Kafka message(s) remain undelivered")
    PUBLISHES.labels(category, "success").inc()


def make_consumer(group_id: str, topic: str) -> Consumer:
    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
    })
    consumer.subscribe([topic])
    return consumer


def dlq_record(msg, error: Exception) -> dict[str, Any]:
    return {
        "specversion": "1.0",
        "id": f"dlq-{msg.topic()}-{msg.partition()}-{msg.offset()}",
        "type": "com.example.enterprise.ops.agentic-runtime.failure.v1",
        "time": datetime.now(timezone.utc).isoformat(),
        "data": {
            "failureReason": str(error)[:2000],
            "sourceTopic": msg.topic(),
            "sourcePartition": msg.partition(),
            "sourceOffset": msg.offset(),
            "rawPayload": msg.value().decode("utf-8", errors="replace"),
        },
    }


def run_event_consumer() -> None:
    start_metrics()
    configure_tracing()
    consumer = make_consumer(os.getenv("KAFKA_EVENT_GROUP_ID", "agentic-runtime-events-v1"), INPUT_TOPIC)
    producer = kafka_producer()
    with postgres_langgraph_checkpointer() as checkpointer:
        graph = build_graph(checkpointer=checkpointer)
        print(f"PostgreSQL-backed agentic runtime consuming {INPUT_TOPIC}")
        try:
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(str(msg.error()))
                try:
                    event = json.loads(msg.value().decode("utf-8"))
                    started = perf_counter()
                    with span("agentic.process_event", {"messaging.destination.name": INPUT_TOPIC}, context=extract_trace_context(msg.headers())):
                        result = start_event(graph, event)
                    WORKFLOW_SECONDS.labels("event").observe(perf_counter() - started)
                    EVENTS.labels("event", "success").inc()
                    if "__interrupt__" in result:
                        request = result["__interrupt__"][0].value
                        payload = {
                            "specversion": "1.0",
                            "id": f"approval-request-{request['caseId']}",
                            "type": "com.example.enterprise.ops.approval.requested.v1",
                            "time": datetime.now(timezone.utc).isoformat(),
                            "data": request,
                        }
                        destination, key = PENDING_TOPIC, request["caseId"]
                        APPROVAL_REQUESTS.inc()
                    else:
                        payload = result["case"]
                        destination, key = CASE_TOPIC, payload["data"]["caseId"]
                except Exception as exc:
                    PROCESSING_ERRORS.labels("event").inc()
                    EVENTS.labels("event", "error").inc()
                    DLQ_EVENTS.labels("event").inc()
                    payload = dlq_record(msg, exc)
                    destination, key = DLQ_TOPIC, payload["id"]
                publish(producer, destination, key, payload, parent_context=extract_trace_context(msg.headers()))
                # Source offset advances only after the corresponding output is acknowledged.
                consumer.commit(message=msg, asynchronous=False)
                print(f"published topic={destination} key={key}")
        except KeyboardInterrupt:
            print("Stopping event consumer")
        finally:
            producer.flush(10)
            consumer.close()


def run_approval_consumer() -> None:
    start_metrics()
    configure_tracing()
    consumer = make_consumer(
        os.getenv("KAFKA_APPROVAL_GROUP_ID", "agentic-runtime-approvals-v1"),
        APPROVAL_TOPIC,
    )
    producer = kafka_producer()
    with postgres_langgraph_checkpointer() as checkpointer:
        graph = build_graph(checkpointer=checkpointer)
        print(f"PostgreSQL-backed approval resumer consuming {APPROVAL_TOPIC}")
        try:
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(str(msg.error()))
                try:
                    event = json.loads(msg.value().decode("utf-8"))
                    data = event.get("data", {})
                    if event.get("type") != "com.example.enterprise.ops.approval.decision.v1":
                        raise ValueError("unsupported approval event type")
                    if data.get("decision") not in {"APPROVED", "REJECTED"}:
                        raise ValueError("invalid approval decision")
                    if data.get("actorRole") != "OPS_APPROVER" or not data.get("actorId"):
                        raise ValueError("approval actor/role claims are missing")
                    if data.get("actionExecuted") is not False:
                        raise ValueError("approval event violates actionExecuted=false invariant")
                    started = perf_counter()
                    with span("agentic.resume_approval", {"messaging.destination.name": APPROVAL_TOPIC}, context=extract_trace_context(msg.headers())):
                        case = resume_event(graph, event)
                    WORKFLOW_SECONDS.labels("approval_resume").observe(perf_counter() - started)
                    EVENTS.labels("approval_resume", "success").inc()
                    APPROVAL_WAITING.dec()
                    payload = case
                    destination, key = CASE_TOPIC, case["data"]["caseId"]
                except Exception as exc:
                    PROCESSING_ERRORS.labels("approval_resume").inc()
                    EVENTS.labels("approval_resume", "error").inc()
                    DLQ_EVENTS.labels("approval_resume").inc()
                    payload = dlq_record(msg, exc)
                    destination, key = DLQ_TOPIC, payload["id"]
                publish(producer, destination, key, payload, parent_context=extract_trace_context(msg.headers()))
                consumer.commit(message=msg, asynchronous=False)
                print(f"published topic={destination} key={key}")
        except KeyboardInterrupt:
            print("Stopping approval consumer")
        finally:
            producer.flush(10)
            consumer.close()


def execute_action(args) -> dict[str, Any]:
    configure_tracing()
    started = perf_counter()
    approval_event_id = get_approval_event_id(args.case_id)
    # Require the durable graph thread to have completed its human-review node.
    with postgres_langgraph_checkpointer() as checkpointer:
        graph = build_graph(checkpointer=checkpointer)
        snapshot = graph.get_state(thread_config(args.case_id))
        if not snapshot or snapshot.next:
            raise PersistenceError("Workflow is not complete; approval resume must finish first")
        case = snapshot.values.get("case")
        if not isinstance(case, dict) or case.get("data", {}).get("status") != "APPROVED_FOR_NEXT_STAGE":
            raise PersistenceError("Workflow case is not approved for the next stage")
        decision = case.get("data", {}).get("approvalDecision") or {}
        if decision.get("approvalEventId") != approval_event_id:
            raise PersistenceError("Workflow checkpoint approval does not match persisted approval")
    try:
        with span("agentic.execute_simulated_action", {"action.name": args.action}):
            result = execute_simulated_action(
                approval_event_id=approval_event_id,
                case_id=args.case_id,
                order_id=args.order_id,
                action=args.action,
                requested_by=args.requested_by,
                idempotency_key=args.idempotency_key,
            )
        ACTION_REQUESTS.labels("success").inc()
        return result
    except Exception:
        ACTION_REQUESTS.labels("error").inc()
        raise
    finally:
        WORKFLOW_SECONDS.labels("action").observe(perf_counter() - started)


def main() -> None:
    parser = argparse.ArgumentParser(description="Integrated PostgreSQL-backed agentic runtime")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("consume-events", help="Consume intelligence events and run the checkpointed graph")
    commands.add_parser("consume-approvals", help="Consume durable decisions and resume checkpointed cases")
    action = commands.add_parser("execute-action", help="Explicitly execute a simulated approved action")
    action.add_argument("--case-id", required=True)
    action.add_argument("--order-id", required=True)
    action.add_argument("--action", choices=["reserve_inventory", "mark_order_ready_for_review", "create_fulfillment_request"], required=True)
    action.add_argument("--requested-by", required=True)
    action.add_argument("--idempotency-key", required=True)
    args = parser.parse_args()

    if args.command == "consume-events":
        run_event_consumer()
    elif args.command == "consume-approvals":
        run_approval_consumer()
    else:
        print(json.dumps(execute_action(args), indent=2, default=str))


if __name__ == "__main__":
    main()
