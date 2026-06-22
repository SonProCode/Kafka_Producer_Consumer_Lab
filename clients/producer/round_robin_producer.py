#!/usr/bin/env python3
from __future__ import annotations

import argparse
from collections import Counter
from confluent_kafka import Producer
from clients.common.events import build_event, encode_event


def main() -> None:
    parser = argparse.ArgumentParser(description="Gửi event key=null để quan sát phân bố qua partition.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--count", type=int, default=30)
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap_server, "client.id": "round-robin-producer"})
    counts: Counter[int] = Counter()

    def report(err, msg) -> None:
        if err:
            print(f"[ERROR] Produce thất bại: {err}")
        else:
            counts[msg.partition()] += 1
            print(f"[EVENT] key=None partition={msg.partition()} offset={msg.offset()}")

    for seq in range(args.count):
        event = build_event("OrderCreated", "order-service", None, {"sequence": seq})
        producer.produce(args.topic, value=encode_event(event), callback=report)
        producer.poll(0)
    producer.flush(20)
    print(f"[INFO] Phân bố message theo partition: {dict(sorted(counts.items()))}")


if __name__ == "__main__":
    main()
