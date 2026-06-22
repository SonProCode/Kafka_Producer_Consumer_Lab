#!/usr/bin/env bash
set -euo pipefail

mkdir -p results
echo "[INFO] Chạy benchmark local Docker. Kết quả không đại diện production capacity benchmark."
docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.producer.burst_producer --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 --topic orders.v1 --count 5000 --acks all --compression lz4 --linger-ms 5 --format json --output results/burst-acks-all-lz4.json
docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.producer.burst_producer --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 --topic orders.v1 --count 5000 --acks 1 --compression none --linger-ms 0 --format csv --output results/burst-acks1-none.csv
echo "[SUCCESS] Benchmark hoàn tất. Xem thư mục results/."
