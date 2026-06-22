#!/usr/bin/env python3
from __future__ import annotations

import argparse
from confluent_kafka import Consumer
from clients.common.events import decode_event


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume event đơn giản và in topic, partition, offset, key, event_id.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--group", default="basic-consumer")
    parser.add_argument("--max-messages", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=30)
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap_server,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([args.topic])
    count = 0
    try:
        while count < args.max_messages:
            msg = consumer.poll(args.timeout)
            if msg is None:
                print("[WARN] Hết thời gian chờ, chưa nhận thêm message.")
                break
            if msg.error():
                print(f"[ERROR] Consumer lỗi: {msg.error()}")
                continue
            event = decode_event(msg.value())
            key = msg.key().decode("utf-8") if msg.key() else None
            print(f"[EVENT] topic={msg.topic()} partition={msg.partition()} offset={msg.offset()} key={key} event_id={event.get('event_id') if event else None}")
            count += 1
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
