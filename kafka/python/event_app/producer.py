"""Publish sample OrderCreated events to Kafka."""

from __future__ import annotations

import argparse
import os
import time

from confluent_kafka import Producer

from event_app.events import create_order_created_event, serialize_event


def delivery_report(error, message) -> None:
    if error is not None:
        print(f"DELIVERY FAILED: {error}")
        return
    print(
        "DELIVERED "
        f"topic={message.topic()} partition={message.partition()} "
        f"offset={message.offset()} key={message.key().decode('utf-8')}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Produce sample order events")
    parser.add_argument("--count", type=int, default=3, help="Number of events to publish")
    args = parser.parse_args()

    if args.count < 1:
        parser.error("--count must be at least 1")

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "orders.events")

    producer = Producer({
        "bootstrap.servers": bootstrap,
        "client.id": "event-streaming-ai-order-producer",
        "enable.idempotence": True,
        "acks": "all",
    })

    for index in range(1, args.count + 1):
        order_id = f"ORD-{int(time.time())}-{index:03d}"
        event = create_order_created_event(
            order_id=order_id,
            customer_id=f"CUST-{1000 + index}",
            amount=f"{(index * 1250) + 499}.00",
        )
        producer.produce(
            topic=topic,
            key=order_id.encode("utf-8"),
            value=serialize_event(event),
            on_delivery=delivery_report,
        )
        producer.poll(0)

    producer.flush(10)


if __name__ == "__main__":
    main()
