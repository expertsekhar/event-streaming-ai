"""Consume and display order events from Kafka."""

from __future__ import annotations

import json
import os
import signal

from confluent_kafka import Consumer, KafkaError


running = True


def stop(*_args) -> None:
    global running
    running = False


def main() -> None:
    global running
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id": os.getenv("KAFKA_CONSUMER_GROUP", "order-event-demo"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    topic = os.getenv("KAFKA_TOPIC", "orders.events")
    consumer.subscribe([topic])

    print(f"Listening on {topic}. Press Ctrl+C to stop.")
    try:
        while running:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(message.error())

            event = json.loads(message.value().decode("utf-8"))
            print(json.dumps({
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
                "key": message.key().decode("utf-8") if message.key() else None,
                "event": event,
            }, indent=2))

            # Commit only after the message has been successfully parsed and handled.
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
