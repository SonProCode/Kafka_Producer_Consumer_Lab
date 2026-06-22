#!/usr/bin/env python3
from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path


def running_in_container() -> bool:
    return Path("/.dockerenv").exists()


def internal_bootstrap_for_docker(bootstrap_server: str) -> str:
    if "localhost:" not in bootstrap_server and "127.0.0.1:" not in bootstrap_server:
        return bootstrap_server
    return os.environ.get("BOOTSTRAP_INTERNAL", "kafka-1:9092,kafka-2:9092,kafka-3:9092")


def run_inside_lab_cli(args: argparse.Namespace) -> int:
    bootstrap_server = internal_bootstrap_for_docker(args.bootstrap_server)
    command = [
        "docker",
        "compose",
        "exec",
        "-T",
        "-e",
        "PYTHONPATH=/workspace",
        "lab-cli",
        "python",
        "-m",
        "clients.common.metadata",
        "--bootstrap-server",
        bootstrap_server,
        "--topic",
        args.topic,
    ]
    print("[INFO] Host Python chưa có package confluent_kafka; chạy lại command trong container lab-cli.", flush=True)
    print(f"[INFO] Bootstrap trong container: {bootstrap_server}", flush=True)
    return subprocess.call(command)


def load_producer_class():
    try:
        from confluent_kafka import Producer
    except ModuleNotFoundError as exc:
        if exc.name == "confluent_kafka" and not running_in_container():
            return None
        raise
    return Producer


def main() -> None:
    parser = argparse.ArgumentParser(description="Xem metadata Kafka để hiểu bootstrap server và broker discovery.")
    parser.add_argument("--bootstrap-server", default="localhost:19092,localhost:29092,localhost:39092")
    parser.add_argument("--topic", default="orders.v1")
    args = parser.parse_args()

    Producer = load_producer_class()
    if Producer is None:
        raise SystemExit(run_inside_lab_cli(args))

    producer = Producer({"bootstrap.servers": args.bootstrap_server, "socket.timeout.ms": 10000})
    metadata = producer.list_topics(topic=args.topic, timeout=10)

    print("[INFO] Bootstrap server chỉ là điểm vào ban đầu. Client đã nhận metadata như sau:")
    print(f"[INFO] Cluster ID: {metadata.cluster_id}, Controller ID: {metadata.controller_id}")
    for broker_id, broker in sorted(metadata.brokers.items()):
        print(f"[BROKER] id={broker_id} host={broker.host} port={broker.port}")
    topic = metadata.topics.get(args.topic)
    if topic:
        for partition_id, partition in sorted(topic.partitions.items()):
            print(
                f"[PARTITION] topic={args.topic} partition={partition_id} "
                f"leader={partition.leader} replicas={partition.replicas} isrs={partition.isrs}"
            )


if __name__ == "__main__":
    main()
