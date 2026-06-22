#!/usr/bin/env bash
set -euo pipefail

TARGET="${1:-kafka-3}"
echo "[INFO] Gỡ network delay/packet loss khỏi ${TARGET}."
docker compose exec -T "${TARGET}" sh -lc "tc qdisc del dev eth0 root || true"
echo "[SUCCESS] Rollback network chaos hoàn tất."
