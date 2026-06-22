#!/usr/bin/env python3
from __future__ import annotations

import argparse
import time
from confluent_kafka import Consumer


def main() -> None:
    parser = argparse.ArgumentParser(description="Auto commit demo: minh họa rủi ro commit không khớp thời điểm xử lý.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--group", default="auto-commit-group")
    parser.add_argument("--sleep-ms", type=int, default=2000)
    args = parser.parse_args()
    consumer = Consumer({"bootstrap.servers": args.bootstrap_server, "group.id": args.group, "enable.auto.commit": True, "auto.commit.interval.ms": 1000, "auto.offset.reset": "earliest"})
    consumer.subscribe([args.topic])
    try:
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                print(f"[ERROR] Consumer lỗi: {msg.error()}")
                continue
            print(f"[EVENT] Auto commit có thể đã commit trong khi business processing còn chạy partition={msg.partition()} offset={msg.offset()}")
            time.sleep(args.sleep_ms / 1000)
    except KeyboardInterrupt:
        print("[INFO] Dừng auto commit consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
