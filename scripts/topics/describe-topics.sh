#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "$0")/../helpers/env.sh"

echo "[INFO] Đang describe các topic chính. Chú ý Leader, Replicas và ISR."
kafka_cli kafka-topics.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" --describe \
  --topic orders.v1
kafka_cli kafka-topics.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" --describe \
  --topic order-state.v1
kafka_cli kafka-topics.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" --describe \
  --topic retention-demo.v1
