#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "$0")/../helpers/env.sh"
TOPIC="${1:-orders.v1}"
PARTITION="${2:-0}"

echo "[INFO] Đang tự phát hiện leader của ${TOPIC} partition ${PARTITION}."
desc="$(kafka_cli kafka-topics.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" --describe --topic "${TOPIC}")"
leader="$(awk -v p="Partition: ${PARTITION}" '$0 ~ p {for(i=1;i<=NF;i++){if($i=="Leader:"){print $(i+1)}}}' <<<"${desc}")"
if [[ -z "${leader}" || "${leader}" == "none" ]]; then
  echo "[ERROR] Không tìm thấy leader. Output describe:"
  echo "${desc}"
  exit 1
fi
container="kafka-${leader}"
echo "[WARN] Leader hiện tại là broker ${leader} (${container}). Sẽ restart container này."
docker compose restart "${container}"
echo "[SUCCESS] Đã restart ${container}. Quan sát Leader election (bầu leader mới) và producer retry."
