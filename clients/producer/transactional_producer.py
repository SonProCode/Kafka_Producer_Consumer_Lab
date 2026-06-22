#!/usr/bin/env python3
from __future__ import annotations

import argparse
from confluent_kafka import Consumer, Producer, TopicPartition
from clients.common.events import build_event, decode_event, encode_event


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume-transform-produce với Kafka transaction.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--input-topic", default="orders.v1")
    parser.add_argument("--output-topic", default="audit.v1")
    parser.add_argument("--group", default="transactional-processor")
    parser.add_argument("--transactional-id", default="tx-producer-lab-1")
    parser.add_argument("--max-messages", type=int, default=5)
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap_server,
        "group.id": args.group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })
    producer = Producer({
        "bootstrap.servers": args.bootstrap_server,
        "transactional.id": args.transactional_id,
        "enable.idempotence": True,
        "acks": "all",
    })
    producer.init_transactions(30)
    consumer.subscribe([args.input_topic])
    processed = 0
    try:
        while processed < args.max_messages:
            msg = consumer.poll(10)
            if msg is None:
                print("[INFO] Chưa có message để xử lý.")
                break
            if msg.error():
                print(f"[ERROR] Consumer lỗi: {msg.error()}")
                continue
            event = decode_event(msg.value()) or {}
            producer.begin_transaction()
            out_key = msg.key()
            out = build_event("AuditEventWritten", "audit-service", out_key.decode("utf-8") if out_key else None, {
                "source_event_id": event.get("event_id"),
                "source_topic": msg.topic(),
                "source_partition": msg.partition(),
                "source_offset": msg.offset(),
            })
            producer.produce(args.output_topic, key=out_key, value=encode_event(out))
            offsets = [TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)]
            metadata = consumer.consumer_group_metadata()
            producer.send_offsets_to_transaction(offsets, metadata, 30)
            producer.commit_transaction(30)
            processed += 1
            print(f"[SUCCESS] Transaction commit source_offset={msg.offset()} output_topic={args.output_topic}")
    finally:
        consumer.close()
        print("[INFO] Kafka transaction chỉ atomic trong Kafka; side effect ngoài Kafka vẫn cần idempotency/outbox.")


if __name__ == "__main__":
    main()
