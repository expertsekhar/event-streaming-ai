"""Event-triggered order intelligence agent.

This baseline uses transparent deterministic rules, not a trained ML model or LLM.
It emits recommendations only; it never executes business actions.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer


def classify_order(event: dict[str, Any], high_value_threshold: Decimal) -> dict[str, Any]:
    """Validate an OrderCreated envelope and create a bounded recommendation."""
    if not isinstance(event, dict):
        raise ValueError("event must be a JSON object")
    data = event.get("data")
    if not isinstance(data, dict):
        raise ValueError("event.data must be an object")

    event_id = event.get("id")
    order_id = data.get("orderId")
    customer_id = data.get("customerId")
    currency = data.get("currency", "INR")
    if not all(isinstance(v, str) and v.strip() for v in (event_id, order_id, customer_id, currency)):
        raise ValueError("event id, orderId, customerId, and currency are required")

    try:
        amount = Decimal(str(data.get("amount")))
    except (InvalidOperation, TypeError):
        raise ValueError("amount must be a valid decimal") from None
    if not amount.is_finite() or amount <= 0:
        raise ValueError("amount must be a positive finite decimal")

    is_high_value = amount >= high_value_threshold
    category = "HIGH_VALUE" if is_high_value else "STANDARD"
    recommendation = (
        "Request authorized human review before fulfillment"
        if is_high_value
        else "Continue through the standard order workflow"
    )
    return {
        "specversion": "1.0",
        "id": f"intelligence-{event_id}",
        "source": "urn:example:order-intelligence-agent",
        "type": "com.example.order.intelligence.v1",
        "time": datetime.now(timezone.utc).isoformat(),
        "data": {
            "sourceEventId": event_id,
            "orderId": order_id,
            "customerId": customer_id,
            "amount": format(amount, "f"),
            "currency": currency,
            "classification": category,
            "signals": ["amount_threshold"] if is_high_value else [],
            "recommendation": recommendation,
            "requiresHumanApproval": is_high_value,
            "actionExecuted": False,
            "policy": "high-value-orders-require-human-approval",
            "agentMode": "deterministic-baseline",
        },
    }


def main() -> None:
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    input_topic = os.getenv("KAFKA_INPUT_TOPIC", "orders.events")
    output_topic = os.getenv("KAFKA_OUTPUT_TOPIC", "ai.order.intelligence")
    dlq_topic = os.getenv("KAFKA_DLQ_TOPIC", "ai.order.intelligence.dlq")
    group_id = os.getenv("KAFKA_GROUP_ID", "event-streaming-ai-intelligence-v1")
    threshold = Decimal(os.getenv("HIGH_VALUE_THRESHOLD", "10000"))

    consumer = Consumer({
        "bootstrap.servers": brokers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({
        "bootstrap.servers": brokers,
        "client.id": "event-streaming-ai-intelligence-agent",
        "enable.idempotence": True,
        "acks": "all",
    })

    consumer.subscribe([input_topic])
    print(f"Listening on {input_topic}; publishing recommendations to {output_topic}")
    print("Policy: recommendations only; high-value orders require human approval.")

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(str(message.error()))

            try:
                event = json.loads(message.value().decode("utf-8"))
                intelligence = classify_order(event, threshold)
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                # Publish poison records to a DLQ before committing the source offset.
                # If the DLQ publish fails, leave the source record uncommitted.
                delivered = {"ok": False, "error": None}

                def on_dlq_delivery(error, _message):
                    delivered["ok"] = error is None
                    delivered["error"] = str(error) if error else None

                producer.produce(
                    dlq_topic,
                    key=message.key(),
                    value=message.value(),
                    headers={"failureReason": str(exc)},
                    on_delivery=on_dlq_delivery,
                )
                remaining = producer.flush(10)
                if remaining or not delivered["ok"]:
                    raise RuntimeError("DLQ delivery failed: " + str(delivered["error"]))
                consumer.commit(message=message, asynchronous=False)
                print(f"ROUTED INVALID EVENT to {dlq_topic}: {exc}")
                continue

            delivered = {"ok": False, "error": None}

            def on_delivery(error, _message):
                delivered["ok"] = error is None
                delivered["error"] = str(error) if error else None

            producer.produce(
                output_topic,
                key=intelligence["data"]["sourceEventId"].encode("utf-8"),
                value=json.dumps(intelligence, separators=(",", ":")).encode("utf-8"),
                on_delivery=on_delivery,
            )
            remaining = producer.flush(10)
            if remaining or not delivered["ok"]:
                raise RuntimeError(f"Intelligence event delivery failed: {delivered['error']}")
            consumer.commit(message=message, asynchronous=False)
            print(
                f"PROCESSED order={intelligence['data']['orderId']} "
                f"class={intelligence['data']['classification']} "
                f"human_approval={intelligence['data']['requiresHumanApproval']}"
            )
    except KeyboardInterrupt:
        print("Stopping agent.")
    finally:
        producer.flush(10)
        consumer.close()


if __name__ == "__main__":
    main()
