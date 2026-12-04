"""Demonstrate application-level retry and dead-letter routing.

For each input message, this example attempts JSON decoding and required-field
validation. Failed records are republished to orders.retry or orders.dlq.
The source offset is committed only after the destination broker acknowledges
the forwarded record. A crash after forwarding but before committing can
duplicate the forwarded record, so downstream processing must be idempotent.
"""
from __future__ import annotations

import json
import os
import signal

from confluent_kafka import Consumer, KafkaError, Producer

from event_app.reliability import route_failed_message

RUNNING = True


def stop(*_args) -> None:
    global RUNNING
    RUNNING = False


def validate(payload: bytes) -> dict:
    event = json.loads(payload.decode("utf-8"))
    if not isinstance(event, dict) or not event.get("id") or not event.get("type"):
        raise ValueError("event must be an object with id and type")
    return event


def main() -> None:
    global RUNNING
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    source_topic = os.getenv("KAFKA_TOPIC", "orders.events")
    max_attempts = int(os.getenv("MAX_ATTEMPTS", "3"))

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": os.getenv("KAFKA_CONSUMER_GROUP", "order-validation-demo"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({
        "bootstrap.servers": bootstrap,
        "client.id": "event-streaming-ai-retry-router",
        "enable.idempotence": True,
        "acks": "all",
    })
    retry_topic = "orders.retry"
    consumer.subscribe([source_topic, retry_topic])
    print(f"Validating {source_topic} and {retry_topic}; max attempts={max_attempts}")

    try:
        while RUNNING:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(message.error())

            try:
                event = validate(message.value())
                print(f"VALID event_id={event['id']}")
            except Exception as exc:
                headers = dict(message.headers() or [])
                try:
                    attempt = int((headers.get("x-attempt") or b"1").decode("utf-8"))
                except (AttributeError, ValueError):
                    attempt = 1
                route = route_failed_message(attempt, max_attempts)
                new_headers = [
                    (key, value) for key, value in headers.items()
                    if key != "x-attempt"
                ]
                new_headers.append(("x-attempt", str(route.next_attempt).encode("utf-8")))
                new_headers.append(("x-failure-reason", str(exc).encode("utf-8")[:1000]))

                delivered = []
                producer.produce(
                    route.topic,
                    key=message.key(),
                    value=message.value(),
                    headers=new_headers,
                    on_delivery=lambda error, _msg: delivered.append(error),
                )
                producer.flush(10)
                if not delivered or delivered[0] is not None:
                    raise RuntimeError(f"Could not forward failed message: {delivered}")
                print(f"ROUTED topic={route.topic} attempt={route.next_attempt}")
            # For valid records, or after successful forwarding, advance source offset.
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
