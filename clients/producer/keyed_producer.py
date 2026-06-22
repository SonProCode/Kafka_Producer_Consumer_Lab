#!/usr/bin/env python3
from __future__ import annotations

import argparse
from confluent_kafka import Producer
from clients.common.events import build_event, encode_event


def main() -> None:
    parser = argparse.ArgumentParser(description="Chứng minh cùng key thường vào cùng partition và giữ ordering trong partition.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--order-id", default="order-keyed-1001")
    parser.add_argument("--count", type=int, default=10)
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap_server, "client.id": "keyed-producer"})

    def report(err, msg) -> None:
        if err:
            print(f"[ERROR] Produce thất bại: {err}")
        else:
            print(f"[EVENT] key={args.order_id} partition={msg.partition()} offset={msg.offset()}")

    for seq in range(args.count):
        event = build_event("OrderLifecycleEvent", "order-service", args.order_id, {"sequence": seq})
        producer.produce(args.topic, key=args.order_id, value=encode_event(event), callback=report)
        producer.poll(0)
    producer.flush(20)
    print("[INFO] Nếu partition giống nhau và offset tăng dần, ordering được đảm bảo trong partition đó.")


if __name__ == "__main__":
    main()
