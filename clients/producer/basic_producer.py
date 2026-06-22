#!/usr/bin/env python3
from __future__ import annotations

import argparse
from confluent_kafka import Producer
from clients.common.events import build_event, encode_event, monotonic_ms


def main() -> None:
    parser = argparse.ArgumentParser(description="Gửi event mẫu và in topic, partition, offset, key, latency.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--key", default="order-1001")
    parser.add_argument("--count", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=15)
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap_server, "client.id": "basic-producer"})
    pending: dict[str, float] = {}

    def report(err, msg) -> None:
        event_id = msg.headers()[0][1].decode("utf-8") if msg.headers() else "unknown"
        started = pending.pop(event_id, monotonic_ms())
        latency = monotonic_ms() - started
        if err:
            print(f"[ERROR] Produce thất bại event_id={event_id}: {err}")
        else:
            print(
                f"[SUCCESS] topic={msg.topic()} partition={msg.partition()} "
                f"offset={msg.offset()} key={msg.key().decode('utf-8') if msg.key() else None} latency_ms={latency:.2f}"
            )

    for i in range(args.count):
        event = build_event("OrderCreated", "order-service", args.key, {"sequence": i})
        pending[event["event_id"]] = monotonic_ms()
        producer.produce(
            args.topic,
            key=args.key.encode("utf-8"),
            value=encode_event(event),
            headers=[("event_id", event["event_id"].encode("utf-8"))],
            callback=report,
        )
        producer.poll(0)
    producer.flush(args.timeout)


if __name__ == "__main__":
    main()
