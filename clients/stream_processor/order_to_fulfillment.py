#!/usr/bin/env python3
from __future__ import annotations

import argparse
from confluent_kafka import Consumer, Producer
from clients.common.events import build_event, decode_event, encode_event


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream processor đơn giản: orders.v1 -> fulfillment.v1.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--input-topic", default="orders.v1")
    parser.add_argument("--output-topic", default="fulfillment.v1")
    parser.add_argument("--group", default="fulfillment-service")
    args = parser.parse_args()
    consumer = Consumer({"bootstrap.servers": args.bootstrap_server, "group.id": args.group, "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    producer = Producer({"bootstrap.servers": args.bootstrap_server, "client.id": "fulfillment-service", "enable.idempotence": True, "acks": "all"})
    consumer.subscribe([args.input_topic])
    try:
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                print(f"[ERROR] Consumer lỗi: {msg.error()}")
                continue
            event = decode_event(msg.value()) or {}
            out = build_event("FulfillmentRequested", "fulfillment-service", event.get("key"), {"source_event_id": event.get("event_id")})
            producer.produce(args.output_topic, key=msg.key(), value=encode_event(out))
            producer.flush(10)
            consumer.commit(msg, asynchronous=False)
            print(f"[SUCCESS] Đã chuyển order offset={msg.offset()} sang fulfillment.v1")
    except KeyboardInterrupt:
        print("[INFO] Dừng stream processor.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
