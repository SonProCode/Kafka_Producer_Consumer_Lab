#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "$0")/../helpers/env.sh"

echo "[INFO] Đang tạo các topic bắt buộc cho e-commerce lab..."

create_topic() {
  local topic="$1" partitions="$2" rf="$3"
  shift 3
  if topic_exists "${topic}"; then
    echo "[INFO] Topic ${topic} đã tồn tại, bỏ qua tạo mới."
  else
    kafka_cli kafka-topics.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" \
      --create --topic "${topic}" --partitions "${partitions}" --replication-factor "${rf}" "$@"
    echo "[SUCCESS] Topic ${topic} đã được tạo thành công."
  fi
}

create_topic orders.v1 6 3
create_topic payments.v1 6 3
create_topic inventory.v1 6 3
create_topic fulfillment.v1 6 3
create_topic notifications.v1 3 3
create_topic dead-letter.orders.v1 3 3
create_topic order-state.v1 3 3 --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.1 --config delete.retention.ms=60000
create_topic audit.v1 3 3 --config cleanup.policy=delete --config retention.ms=86400000
create_topic retention-demo.v1 3 3 --config cleanup.policy=delete --config retention.ms=60000 --config segment.ms=15000 --config segment.bytes=1048576
create_topic large-message-demo.v1 1 3 --config max.message.bytes=1048576

echo "[SUCCESS] Hoàn tất bootstrap topic."
