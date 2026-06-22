#!/usr/bin/env python3
from __future__ import annotations

import argparse
import psycopg2
from confluent_kafka import Consumer
from clients.common.events import decode_event


def main() -> None:
    parser = argparse.ArgumentParser(description="Idempotent consumer lưu event_id đã xử lý vào PostgreSQL để bỏ qua duplicate.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    parser.add_argument("--group", default="idempotent-consumer-group")
    parser.add_argument("--postgres-dsn", default="dbname=kafka_lab user=kafka_lab password=kafka_lab host=localhost port=15432")
    parser.add_argument("--max-messages", type=int, default=20)
    args = parser.parse_args()

    conn = psycopg2.connect(args.postgres_dsn)
    conn.autocommit = False
    consumer = Consumer({"bootstrap.servers": args.bootstrap_server, "group.id": args.group, "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([args.topic])
    processed = 0
    try:
        while processed < args.max_messages:
            msg = consumer.poll(10)
            if msg is None:
                break
            if msg.error():
                print(f"[ERROR] Consumer lỗi: {msg.error()}")
                continue
            event = decode_event(msg.value()) or {}
            event_id = event.get("event_id")
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO processed_events(event_id, consumer_name, topic, partition_id, offset_id) VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                        (event_id, "idempotent-consumer", msg.topic(), msg.partition(), msg.offset()),
                    )
                    inserted = cur.rowcount == 1
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            if inserted:
                print(f"[PROCESS] Xử lý business event_id={event_id} offset={msg.offset()}")
            else:
                print(f"[SKIP] Duplicate event_id={event_id}, bỏ qua business processing.")
            consumer.commit(msg, asynchronous=False)
            processed += 1
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
