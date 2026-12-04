"""Repeatable Kafka producer benchmark for isolated lab clusters.

Reports offered throughput, acknowledged throughput, and end-to-end producer
acknowledgement latency. It is a producer benchmark, not an end-to-end agent SLA.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import time
from threading import Lock
from confluent_kafka import Producer


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * p)))
    return ordered[index]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="phase18.loadtest")
    parser.add_argument("--records", type=int, default=10000)
    parser.add_argument("--payload-bytes", type=int, default=512)
    parser.add_argument("--compression", choices=["none", "gzip", "snappy", "lz4", "zstd"], default="lz4")
    parser.add_argument("--linger-ms", type=int, default=10)
    parser.add_argument("--batch-size", type=int, default=65536)
    parser.add_argument("--rate", type=float, default=0, help="offered records/sec; 0 means unthrottled")
    args = parser.parse_args()
    if args.records <= 0 or args.payload_bytes < 1 or args.rate < 0:
        parser.error("records and payload-bytes must be positive; rate cannot be negative")

    lock = Lock()
    latencies: list[float] = []
    failures: list[str] = []
    acknowledged = 0
    payload = json.dumps({"type": "phase18.loadtest", "data": {"blob": "x" * args.payload_bytes}}).encode()

    def delivered(error, message, sent_at):
        nonlocal acknowledged
        with lock:
            if error:
                failures.append(str(error))
            else:
                acknowledged += 1
                latencies.append((time.perf_counter() - sent_at) * 1000)

    producer = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "client.id": "phase18-kafka-load-test",
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": args.compression,
        "linger.ms": args.linger_ms,
        "batch.size": args.batch_size,
        "buffer.memory": 67108864,
        "max.in.flight.requests.per.connection": 5,
    })
    started = time.perf_counter()
    for index in range(args.records):
        if args.rate:
            target = started + index / args.rate
            while time.perf_counter() < target:
                producer.poll(0)
                time.sleep(0.0005)
        sent_at = time.perf_counter()
        while True:
            try:
                producer.produce(
                    args.topic, key=f"phase18-{index}".encode(), value=payload,
                    on_delivery=lambda err, msg, t=sent_at: delivered(err, msg, t),
                )
                break
            except BufferError:
                producer.poll(0.01)
        producer.poll(0)
    remaining = producer.flush(120)
    elapsed = time.perf_counter() - started
    with lock:
        summary = {
            "topic": args.topic, "offered_records": args.records,
            "acknowledged_records": acknowledged, "undelivered_in_queue": remaining,
            "elapsed_seconds": round(elapsed, 3),
            "acknowledged_records_per_second": round(acknowledged / elapsed, 2),
            "payload_bytes": len(payload), "compression": args.compression,
            "linger_ms": args.linger_ms, "batch_size": args.batch_size,
            "ack_latency_ms": {
                "p50": round(percentile(latencies, .50), 2),
                "p95": round(percentile(latencies, .95), 2),
                "p99": round(percentile(latencies, .99), 2),
                "mean": round(statistics.mean(latencies), 2) if latencies else None,
            },
            "failure_count": len(failures), "sample_failures": failures[:5],
        }
    print(json.dumps(summary, indent=2))
    if remaining or failures or acknowledged != args.records:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
