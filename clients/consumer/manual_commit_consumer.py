#!/usr/bin/env python3
from __future__ import annotations

import argparse
from confluent_kafka import Consumer


def main() -> None:
    parser = argparse.ArgumentParser(description="Manual commit: chỉ commit offset sau khi xử lý thành công.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--group", default="manual-commit-group")
    parser.add_argument("--max-messages", type=int, default=10)
    args = parser.parse_args()
    consumer = Consumer({"bootstrap.servers": args.bootstrap_server, "group.id": args.group, "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([args.topic])
    try:
        for _ in range(args.max_messages):
            msg = consumer.poll(10)
            if msg is None:
                break
            if msg.error():
                print(f"[ERROR] Consumer lỗi: {msg.error()}")
                continue
            print(f"[PROCESS] Đã xử lý partition={msg.partition()} offset={msg.offset()}, chuẩn bị commit.")
            consumer.commit(msg, asynchronous=False)
            print(f"[COMMIT] Commit thành công offset tiếp theo cho partition={msg.partition()}.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
