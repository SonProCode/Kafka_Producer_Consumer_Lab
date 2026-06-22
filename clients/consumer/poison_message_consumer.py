#!/usr/bin/env python3
from __future__ import annotations

import argparse
from collections import defaultdict
from confluent_kafka import Consumer, Producer
from clients.common.events import decode_event, encode_event, build_event


def main() -> None:
    parser = argparse.ArgumentParser(description="Retry giới hạn và đẩy poison message vào Dead Letter Topic.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--dlt-topic", default="dead-letter.orders.v1")
    parser.add_argument("--group", default="poison-consumer-group")
    parser.add_argument("--max-retries", type=int, default=3)
    args = parser.parse_args()

    consumer = Consumer({"bootstrap.servers": args.bootstrap_server, "group.id": args.group, "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    producer = Producer({"bootstrap.servers": args.bootstrap_server, "client.id": "poison-dlt-producer"})
    attempts: defaultdict[tuple[str, int, int], int] = defaultdict(int)
    consumer.subscribe([args.topic])
    try:
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                print(f"[ERROR] Consumer lỗi: {msg.error()}")
                continue
            identity = (msg.topic(), msg.partition(), msg.offset())
            event = decode_event(msg.value()) or {}
            should_fail = event.get("payload", {}).get("poison") is True or event.get("event_type") == "PoisonMessage"
            if not should_fail:
                print(f"[SUCCESS] Xử lý message bình thường offset={msg.offset()}")
                consumer.commit(msg, asynchronous=False)
                continue
            attempts[identity] += 1
            if attempts[identity] <= args.max_retries:
                print(f"[WARN] Poison message offset={msg.offset()} retry={attempts[identity]}/{args.max_retries}")
                continue
            dlt_event = build_event("DeadLetterRecorded", "poison-message-consumer", msg.key().decode("utf-8") if msg.key() else None, {
                "reason": "Poison message sau số lần retry giới hạn",
                "source_topic": msg.topic(),
                "source_partition": msg.partition(),
                "source_offset": msg.offset(),
                "original_event": event,
            })
            producer.produce(args.dlt_topic, key=msg.key(), value=encode_event(dlt_event), headers=[("error_reason", "poison_message")])
            producer.flush(10)
            consumer.commit(msg, asynchronous=False)
            print(f"[SUCCESS] Đã gửi poison message vào {args.dlt_topic} và commit offset để không block partition.")
    except KeyboardInterrupt:
        print("[INFO] Dừng poison consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
