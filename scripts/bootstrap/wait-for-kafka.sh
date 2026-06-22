#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "$0")/../helpers/env.sh"

echo "[INFO] Đang chờ Kafka cluster KRaft sẵn sàng..."
for i in $(seq 1 60); do
  if docker compose exec -T lab-cli kafka-broker-api-versions.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" >/dev/null 2>&1; then
    echo "[SUCCESS] Kafka cluster đã phản hồi metadata."
    exit 0
  fi
  echo "[INFO] Kafka chưa sẵn sàng, thử lại lần ${i}/60..."
  sleep 3
done

echo "[ERROR] Kafka cluster không sẵn sàng sau thời gian chờ."
docker compose ps
exit 1
