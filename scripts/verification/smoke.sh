#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "$0")/../helpers/env.sh"

echo "[INFO] Đang chạy smoke test Kafka Operations Lab..."

broker_count="$(kafka_cli kafka-broker-api-versions.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" | grep -c 'id:')"
if [[ "${broker_count}" -lt 3 ]]; then
  echo "[ERROR] Broker khả dụng ít hơn 3. Hiện thấy: ${broker_count}."
  exit 1
fi
echo "[SUCCESS] Phát hiện đủ ${broker_count} broker."

"$(dirname "$0")/../topics/create-topics.sh"

echo "[INFO] Gửi message keyed mẫu vào orders.v1..."
docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.producer.basic_producer --bootstrap-server "${BOOTSTRAP_INTERNAL}" --topic orders.v1 --key smoke-order --count 1

echo "[INFO] Consume message bằng group smoke-group..."
docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.consumer.basic_consumer --bootstrap-server "${BOOTSTRAP_INTERNAL}" --topic orders.v1 --group smoke-group --max-messages 1 --timeout 15

KAFKA_UI_PORT="${KAFKA_UI_PORT:-18080}"
if [[ -f .env ]]; then
  KAFKA_UI_PORT="$(grep -E '^KAFKA_UI_PORT=' .env | tail -n1 | cut -d= -f2- || echo "${KAFKA_UI_PORT}")"
fi
if curl -fsS "http://localhost:${KAFKA_UI_PORT}/" >/dev/null; then
  echo "[SUCCESS] Kafka UI phản hồi tại http://localhost:${KAFKA_UI_PORT}."
else
  echo "[ERROR] Kafka UI chưa phản hồi."
  exit 1
fi

echo "[SUCCESS] Smoke test hoàn tất."
