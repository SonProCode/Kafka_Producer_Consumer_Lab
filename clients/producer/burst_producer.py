#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
from pathlib import Path
from confluent_kafka import Producer
from clients.common.events import build_event, encode_event, monotonic_ms


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round((p / 100) * (len(ordered) - 1))))
    return ordered[index]


def main() -> None:
    parser = argparse.ArgumentParser(description="Producer burst để benchmark throughput và latency local Docker.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--payload-size", type=int, default=512)
    parser.add_argument("--linger-ms", type=int, default=5)
    parser.add_argument("--batch-size", type=int, default=32768)
    parser.add_argument("--compression", choices=["none", "lz4", "zstd"], default="lz4")
    parser.add_argument("--acks", choices=["1", "all"], default="all")
    parser.add_argument("--format", choices=["json", "csv"], default="json")
    parser.add_argument("--output")
    args = parser.parse_args()

    compression = None if args.compression == "none" else args.compression
    producer = Producer({
        "bootstrap.servers": args.bootstrap_server,
        "client.id": "burst-producer",
        "acks": args.acks,
        "linger.ms": args.linger_ms,
        "batch.size": args.batch_size,
        "compression.type": compression or "none",
        "enable.idempotence": args.acks == "all",
    })
    started: dict[str, float] = {}
    latencies: list[float] = []
    success = 0
    failed = 0

    def report(err, msg) -> None:
        nonlocal success, failed
        event_id = msg.headers()[0][1].decode("utf-8") if msg.headers() else ""
        sent_at = started.pop(event_id, monotonic_ms())
        if err:
            failed += 1
        else:
            success += 1
            latencies.append(monotonic_ms() - sent_at)

    filler = "x" * max(0, args.payload_size - 200)
    begin = monotonic_ms()
    for i in range(args.count):
        key = f"order-{i % 100}"
        event = build_event("OrderCreated", "load-generator", key, {"sequence": i, "data": filler})
        started[event["event_id"]] = monotonic_ms()
        producer.produce(args.topic, key=key, value=encode_event(event), headers=[("event_id", event["event_id"].encode("utf-8"))], callback=report)
        producer.poll(0)
    producer.flush(60)
    duration_s = max((monotonic_ms() - begin) / 1000, 0.001)
    mb = (args.count * args.payload_size) / (1024 * 1024)
    result = {
        "records": args.count,
        "success": success,
        "failed": failed,
        "duration_sec": round(duration_s, 3),
        "records_per_sec": round(success / duration_s, 2),
        "mb_per_sec": round(mb / duration_s, 3),
        "p50_latency_ms": round(statistics.median(latencies), 3) if latencies else 0,
        "p95_latency_ms": round(percentile(latencies, 95), 3),
        "p99_latency_ms": round(percentile(latencies, 99), 3),
        "acks": args.acks,
        "compression": args.compression,
        "linger_ms": args.linger_ms,
        "batch_size": args.batch_size,
    }
    if args.output:
        path = Path(args.output)
        path.parent.mkdir(parents=True, exist_ok=True)
        if args.format == "csv":
            with path.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=list(result.keys()))
                writer.writeheader()
                writer.writerow(result)
        else:
            path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2), file=sys.stdout)


if __name__ == "__main__":
    main()
