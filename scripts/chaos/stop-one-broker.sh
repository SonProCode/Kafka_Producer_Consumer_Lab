#!/usr/bin/env bash
set -euo pipefail

BROKER="${1:-kafka-3}"
echo "[WARN] Scenario chaos: stop một broker bằng docker compose stop ${BROKER}."
echo "[INFO] Rollback: docker compose start ${BROKER}"
docker compose stop "${BROKER}"
echo "[SUCCESS] Đã stop ${BROKER}. Hãy chạy scripts/topics/describe-topics.sh để xem ISR shrink."
