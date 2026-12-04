"""Explicit, bounded DLQ redrive utility.

Dry-run is the default. Execution requires --execute, an explicit target topic,
a named consumer group, a record cap, and a rate limit. Use only after triage.
"""
from __future__ import annotations

import argparse
import json
import os
import time
from confluent_kafka import Consumer, Producer, KafkaError


def main() -> None:
    parser = argparse.ArgumentParser(description="Review or redrive raw records from an isolated DLQ")
    parser.add_argument("--dlq-topic", default=os.getenv("KAFKA_DLQ_TOPIC", "enterprise.ops.agentic-runtime.dlq"))
    parser.add_argument("--target-topic", required=True)
    parser.add_argument("--group-id", required=True)
    parser.add_argument("--max-records", type=int, default=10)
    parser.add_argument("--rate-per-second", type=float, default=1.0)
    parser.add_argument("--key", default="", help="Explicit Kafka key for replayed records")
    parser.add_argument("--execute", action="store_true", help="Actually publish; otherwise only preview")
    args = parser.parse_args()
    if args.max_records < 1 or args.max_records > 1000 or args.rate_per_second <= 0:
        parser.error("max-records must be 1..1000 and rate-per-second must be positive")
    if args.dlq_topic == args.target_topic:
        parser.error("DLQ and target topics must differ")

    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id": args.group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })
    producer = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "enable.idempotence": True, "acks": "all",
    })
    consumer.subscribe([args.dlq_topic])
    count = 0
    try:
        while count < args.max_records:
            msg = consumer.poll(1.0)
            if msg is None:
                break
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(str(msg.error()))
            record = json.loads(msg.value().decode("utf-8"))
            data = record.get("data", {})
            raw = data.get("rawPayload")
            if not isinstance(raw, str):
                print(json.dumps({"offset": msg.offset(), "status": "SKIP_NO_RAW_PAYLOAD"}))
                consumer.commit(message=msg, asynchronous=False)
                continue
            try:
                replay_value = raw.encode("utf-8")
                json.loads(replay_value.decode("utf-8"))
            except (UnicodeError, json.JSONDecodeError):
                print(json.dumps({"offset": msg.offset(), "status": "SKIP_INVALID_JSON"}))
                consumer.commit(message=msg, asynchronous=False)
                continue
            preview = {"source": args.dlq_topic, "offset": msg.offset(),
                       "sourceTopic": data.get("sourceTopic"),
                       "targetTopic": args.target_topic, "payloadBytes": len(replay_value)}
            if not args.execute:
                print(json.dumps({**preview, "status": "DRY_RUN"}))
                count += 1
                continue
            producer.produce(
                args.target_topic, key=(args.key or record.get("id", "")).encode(),
                value=replay_value,
                headers=[("x-redrive-source", args.dlq_topic.encode()),
                         ("x-redrive-record-id", str(record.get("id", "")).encode())],
            )
            if producer.flush(30):
                raise RuntimeError("Kafka publish did not complete; DLQ offset was not committed")
            consumer.commit(message=msg, asynchronous=False)
            print(json.dumps({**preview, "status": "PUBLISHED_AND_COMMITTED"}))
            count += 1
            time.sleep(1.0 / args.rate_per_second)
    finally:
        producer.flush(10)
        consumer.close()
    print(f"Processed {count} DLQ record(s); execute={args.execute}")


if __name__ == "__main__":
    main()
