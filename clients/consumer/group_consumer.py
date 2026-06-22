#!/usr/bin/env python3
from __future__ import annotations

import argparse
from confluent_kafka import Consumer
from clients.common.events import decode_event


def main() -> None:
    parser = argparse.ArgumentParser(description="Consumer group demo với log assignment và rebalance.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--group", default="lab-rebalance")
    parser.add_argument("--client-id", default="group-consumer")
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap_server,
        "group.id": args.group,
        "client.id": args.client_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "partition.assignment.strategy": "cooperative-sticky",
    })

    def on_assign(c, partitions) -> None:
        print(f"[REBALANCE] Được assign partitions: {partitions}")
        c.incremental_assign(partitions)

    def on_revoke(c, partitions) -> None:
        print(f"[REBALANCE] Bị revoke partitions: {partitions}")
        c.incremental_unassign(partitions)

    consumer.subscribe([args.topic], on_assign=on_assign, on_revoke=on_revoke)
    print(f"[INFO] Consumer group ID: {args.group}. Nhấn Ctrl+C để dừng một consumer và quan sát rebalance.")
    try:
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                print(f"[ERROR] Consumer lỗi: {msg.error()}")
                continue
            event = decode_event(msg.value())
            print(f"[EVENT] client={args.client_id} partition={msg.partition()} offset={msg.offset()} event_id={event.get('event_id') if event else None}")
            consumer.commit(msg, asynchronous=False)
    except KeyboardInterrupt:
        print("[INFO] Đang đóng consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
