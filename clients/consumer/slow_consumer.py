#!/usr/bin/env python3
from __future__ import annotations

import argparse
import time
from confluent_kafka import Consumer


def main() -> None:
    parser = argparse.ArgumentParser(description="Consumer chậm để tạo Consumer lag (độ trễ tiêu thụ) và backpressure.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--group", default="slow-consumer-group")
    parser.add_argument("--sleep-ms", type=int, default=1000)
    parser.add_argument("--max-poll-interval-ms", type=int, default=300000)
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap_server,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "max.poll.interval.ms": args.max_poll_interval_ms,
    })
    consumer.subscribe([args.topic])
    try:
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                print(f"[ERROR] Consumer lỗi: {msg.error()}")
                continue
            print(f"[EVENT] Xử lý chậm partition={msg.partition()} offset={msg.offset()} sleep_ms={args.sleep_ms}")
            time.sleep(args.sleep_ms / 1000)
            consumer.commit(msg, asynchronous=False)
    except KeyboardInterrupt:
        print("[INFO] Dừng slow consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
