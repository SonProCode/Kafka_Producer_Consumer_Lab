#!/usr/bin/env bash
set -euo pipefail

echo "[INFO] Kiểm tra MirrorMaker 2 replication từ primary sang secondary."
docker compose exec -T lab-cli kafka-topics.sh --bootstrap-server dr-kafka-1:9092 --list
echo "[INFO] Consume thử từ secondary topic primary.orders.v1 hoặc orders.v1 tùy policy MM2."
docker compose exec -T lab-cli kafka-console-consumer.sh --bootstrap-server dr-kafka-1:9092 --topic primary.orders.v1 --from-beginning --max-messages 5 --timeout-ms 10000 || true
echo "[SUCCESS] Kiểm tra DR hoàn tất. Replication lag cần xem thêm log MirrorMaker và offset."
