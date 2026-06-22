#!/usr/bin/env python3
from __future__ import annotations

import argparse
import os
from confluent_kafka import Consumer


def main() -> None:
    parser = argparse.ArgumentParser(description="Xử lý một message rồi exit trước khi commit để chứng minh duplicate processing.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--group", default="crash-before-commit-group")
    args = parser.parse_args()
    consumer = Consumer({"bootstrap.servers": args.bootstrap_server, "group.id": args.group, "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([args.topic])
    msg = consumer.poll(20)
    if msg is None or msg.error():
        print("[WARN] Không nhận được message hợp lệ để crash demo.")
        consumer.close()
        return
    print(f"[PROCESS] Đã xử lý business side effect cho partition={msg.partition()} offset={msg.offset()}.")
    print("[CRASH] Cố tình thoát trước commit. Chạy lại consumer cùng group sẽ thấy message này được xử lý lại.")
    os._exit(2)


if __name__ == "__main__":
    main()
