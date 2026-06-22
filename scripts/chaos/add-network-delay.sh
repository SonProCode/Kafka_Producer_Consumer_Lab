#!/usr/bin/env bash
set -euo pipefail

TARGET="${1:-kafka-3}"
DELAY_MS="${2:-200}"

echo "[WARN] Thêm network delay ${DELAY_MS}ms vào container ${TARGET} qua nsenter/tc trong phạm vi container."
echo "[INFO] Rollback: ./scripts/chaos/rollback-network.sh ${TARGET}"
docker compose exec -T chaos-toolbox sh -lc "apk add --no-cache iproute2 >/dev/null 2>&1 || true"
docker compose exec -T "${TARGET}" sh -lc "tc qdisc replace dev eth0 root netem delay ${DELAY_MS}ms" || {
  echo "[ERROR] Không thêm được delay. Cần container có quyền NET_ADMIN hoặc chạy bằng chaos-toolbox gắn namespace."
  exit 1
}
echo "[SUCCESS] Đã thêm delay. Kiểm tra producer latency và ISR."
