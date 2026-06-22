#!/usr/bin/env python3
from __future__ import annotations

import argparse
from confluent_kafka import Producer
from clients.common.events import build_event, encode_event


def main() -> None:
    parser = argparse.ArgumentParser(description="Demo acks=0/1/all, retry, timeout và idempotent producer.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--acks", choices=["0", "1", "all"], default="all")
    parser.add_argument("--idempotence", action="store_true")
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--request-timeout-ms", type=int, default=10000)
    parser.add_argument("--delivery-timeout-ms", type=int, default=30000)
    args = parser.parse_args()

    conf = {
        "bootstrap.servers": args.bootstrap_server,
        "client.id": "acks-producer",
        "acks": args.acks,
        "retries": 5,
        "request.timeout.ms": args.request_timeout_ms,
        "delivery.timeout.ms": args.delivery_timeout_ms,
        "enable.idempotence": args.idempotence,
    }
    producer = Producer(conf)

    def report(err, msg) -> None:
        if err:
            print(f"[ERROR] Delivery report lỗi: {err}")
        else:
            print(f"[SUCCESS] acks={args.acks} idempotence={args.idempotence} partition={msg.partition()} offset={msg.offset()}")

    for i in range(args.count):
        key = f"acks-order-{i % 3}"
        event = build_event("OrderCreated", "order-service", key, {"sequence": i, "acks": args.acks})
        producer.produce(args.topic, key=key, value=encode_event(event), callback=report)
        producer.poll(0)
    producer.flush(args.delivery_timeout_ms / 1000)


if __name__ == "__main__":
    main()
