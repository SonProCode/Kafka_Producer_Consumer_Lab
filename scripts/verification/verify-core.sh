#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "$0")/../helpers/env.sh"

echo "[INFO] Đang verify core cluster: broker, topic, replication factor, ISR và flow producer/consumer."

required_topics=(orders.v1 payments.v1 inventory.v1 fulfillment.v1 notifications.v1 dead-letter.orders.v1 order-state.v1 audit.v1 retention-demo.v1 large-message-demo.v1)
broker_count="$(kafka_cli kafka-broker-api-versions.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" | grep -c 'id:')"
[[ "${broker_count}" -ge 3 ]] || { echo "[ERROR] Broker khả dụng ít hơn 3."; exit 1; }

for topic in "${required_topics[@]}"; do
  topic_exists "${topic}" || { echo "[ERROR] Thiếu topic ${topic}."; exit 1; }
  desc="$(kafka_cli kafka-topics.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" --describe --topic "${topic}")"
  if [[ "${topic}" != "__"* ]] && ! grep -q "ReplicationFactor: 3" <<<"${desc}"; then
    echo "[ERROR] Topic ${topic} không có replication factor = 3."
    echo "${desc}"
    exit 1
  fi
  if grep -E "Isr:($|[^0-9]*$)" <<<"${desc}" >/dev/null; then
    echo "[ERROR] Topic ${topic} có ISR rỗng."
    echo "${desc}"
    exit 1
  fi
done

docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.producer.basic_producer --bootstrap-server "${BOOTSTRAP_INTERNAL}" --topic orders.v1 --key verify-core --count 3
docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.consumer.basic_consumer --bootstrap-server "${BOOTSTRAP_INTERNAL}" --topic orders.v1 --group verify-core-group --max-messages 1 --timeout 15

echo "[SUCCESS] Core cluster đạt các kiểm tra bắt buộc."
