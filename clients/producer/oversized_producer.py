#!/usr/bin/env python3
from __future__ import annotations

import argparse
from confluent_kafka import Producer


def main() -> None:
    parser = argparse.ArgumentParser(description="Gửi message quá lớn để demo lỗi RecordTooLarge một cách an toàn.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="large-message-demo.v1")
    parser.add_argument("--size-mb", type=int, default=2)
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap_server, "message.max.bytes": 1024 * 1024})
    payload = b"x" * (args.size_mb * 1024 * 1024)

    def report(err, msg) -> None:
        if err:
            print(f"[EXPECTED-ERROR] Produce oversized message thất bại: {err}")
            print("[INFO] Đây là lỗi mong đợi. Khôi phục bằng cách giảm payload hoặc dùng object storage rồi gửi reference qua Kafka.")
        else:
            print(f"[WARN] Message đã ghi được partition={msg.partition()} offset={msg.offset()}, kiểm tra giới hạn topic/broker.")

    producer.produce(args.topic, key="oversized", value=payload, callback=report)
    producer.flush(20)


if __name__ == "__main__":
    main()
