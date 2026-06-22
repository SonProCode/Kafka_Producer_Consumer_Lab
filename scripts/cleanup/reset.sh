#!/usr/bin/env bash
set -euo pipefail

echo "[WARN] Lệnh này xóa container và Docker volume của lab, bao gồm dữ liệu Kafka/PostgreSQL local."
docker compose -f docker-compose.yml -f docker-compose.monitoring.yml -f docker-compose.chaos.yml -f docker-compose.scale.yml -f docker-compose.dr.yml down -v --remove-orphans
docker compose -f docker-compose.security.yml down -v --remove-orphans || true
echo "[SUCCESS] Đã reset môi trường lab local."
