"""Enterprise Intelligence Operations Center capstone.

A deterministic multi-role orchestration example. Agents are bounded functions,
not autonomous LLMs. It creates case recommendations and never executes actions.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer


def validate_intelligence(event: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(event, dict) or not isinstance(event.get("data"), dict):
        raise ValueError("intelligence event and data object are required")
    data = event["data"]
    required = ("sourceEventId", "orderId", "customerId", "classification")
    if any(not isinstance(data.get(k), str) or not data[k].strip() for k in required):
        raise ValueError("required intelligence fields are missing")
    if data.get("classification") not in ("STANDARD", "HIGH_VALUE"):
        raise ValueError("unsupported classification")
    if not isinstance(data.get("requiresHumanApproval"), bool):
        raise ValueError("requiresHumanApproval must be boolean")
    return data


def risk_agent(data: dict[str, Any]) -> dict[str, Any]:
    """Evaluate deterministic risk signals from the upstream intelligence event."""
    high = data["classification"] == "HIGH_VALUE"
    return {
        "riskLevel": "HIGH" if high else "NORMAL",
        "riskSignals": list(data.get("signals") or []),
        "approvalRequired": high or data["requiresHumanApproval"],
        "riskAgent": "rules-v1",
    }


def operations_agent(data: dict[str, Any], risk: dict[str, Any]) -> dict[str, Any]:
    """Recommend the next operational step without invoking external tools."""
    if risk["approvalRequired"]:
        return {
            "queue": "human-review",
            "priority": "P1",
            "nextStep": "Obtain authorized human review before fulfillment",
            "operationsAgent": "workflow-rules-v1",
        }
    return {
        "queue": "standard-processing",
        "priority": "P3",
        "nextStep": "Continue the standard order workflow",
        "operationsAgent": "workflow-rules-v1",
    }


def orchestrate(event: dict[str, Any]) -> dict[str, Any]:
    """Supervisor coordinates specialist agents and creates an auditable case."""
    data = validate_intelligence(event)
    risk = risk_agent(data)
    operations = operations_agent(data, risk)
    source_id = data["sourceEventId"]
    return {
        "specversion": "1.0",
        "id": f"ops-case-{source_id}",
        "source": "urn:example:enterprise-operations-center",
        "type": "com.example.enterprise.ops.case.created.v1",
        "time": datetime.now(timezone.utc).isoformat(),
        "data": {
            "caseId": f"CASE-{source_id}",
            "sourceEventId": source_id,
            "orderId": data["orderId"],
            "customerId": data["customerId"],
            "classification": data["classification"],
            "risk": risk,
            "operations": operations,
            "status": "PENDING_HUMAN_REVIEW" if risk["approvalRequired"] else "RECOMMENDED",
            "approvalRequired": risk["approvalRequired"],
            "actionExecuted": False,
            "supervisor": "enterprise-ops-supervisor-v1",
            "createdAt": datetime.now(timezone.utc).isoformat(),
        },
    }


def main() -> None:
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    input_topic = os.getenv("KAFKA_INPUT_TOPIC", "ai.order.intelligence")
    output_topic = os.getenv("KAFKA_OUTPUT_TOPIC", "enterprise.ops.cases")
    dlq_topic = os.getenv("KAFKA_DLQ_TOPIC", "enterprise.ops.dlq")
    consumer = Consumer({
        "bootstrap.servers": brokers,
        "group.id": os.getenv("KAFKA_GROUP_ID", "enterprise-ops-center-v1"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({
        "bootstrap.servers": brokers,
        "client.id": "enterprise-intelligence-ops-center",
        "enable.idempotence": True,
        "acks": "all",
    })
    consumer.subscribe([input_topic])
    print(f"Operations center consuming {input_topic}; cases -> {output_topic}")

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
                source = json.loads(msg.value().decode("utf-8"))
                case = orchestrate(source)
                destination = output_topic
                payload = case
                key = case["data"]["caseId"]
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                destination = dlq_topic
                payload = {
                    "failureReason": str(exc),
                    "sourceTopic": msg.topic(),
                    "sourcePartition": msg.partition(),
                    "sourceOffset": msg.offset(),
                    "rawPayload": msg.value().decode("utf-8", errors="replace"),
                    "recordedAt": datetime.now(timezone.utc).isoformat(),
                }
                key = str(msg.key() or b"invalid").encode("utf-8", errors="replace").decode("utf-8")

            state = {"delivered": False, "error": None}

            def delivered(error, _message):
                state["delivered"] = error is None
                state["error"] = str(error) if error else None

            producer.produce(
                destination,
                key=key.encode("utf-8"),
                value=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
                on_delivery=delivered,
            )
            remaining = producer.flush(10)
            if remaining or not state["delivered"]:
                raise RuntimeError("Output delivery failed: " + str(state["error"]))
            consumer.commit(message=msg, asynchronous=False)
            print(f"PUBLISHED {destination} key={key}")
    except KeyboardInterrupt:
        print("Stopping operations center.")
    finally:
        producer.flush(10)
        consumer.close()


if __name__ == "__main__":
    main()
