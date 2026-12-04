"""Publish controlled malformed test records for the Phase 17 DLQ exercise.

Only use against an isolated lab topic. Never point this utility at production.
"""
from __future__ import annotations

import argparse
import os
from confluent_kafka import Producer


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish a controlled failure-injection record")
    parser.add_argument("--topic", default=os.getenv("KAFKA_INPUT_TOPIC", "ai.order.intelligence"))
    parser.add_argument("--scenario", choices=["malformed-json", "invalid-contract"], required=True)
    args = parser.parse_args()
    producer = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "enable.idempotence": True,
        "acks": "all",
    })
    if args.scenario == "malformed-json":
        value = b'{"specversion":'
    else:
        value = b'{"specversion":"1.0","id":"failure-injection-invalid","type":"com.example.order.intelligence.v1","data":{"sourceEventId":""}}'
    producer.produce(args.topic, key=b"phase17-failure-injection", value=value)
    remaining = producer.flush(15)
    if remaining:
        raise RuntimeError(f"{remaining} test record(s) were not acknowledged")
    print(f"Published {args.scenario} test record to isolated topic {args.topic}")


if __name__ == "__main__":
    main()
