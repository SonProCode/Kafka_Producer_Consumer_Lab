#!/usr/bin/env bash
set -euo pipefail

echo "[INFO] Script mẫu tạo SCRAM users và ACL. Chạy sau khi kafka-secure healthy."
echo "[WARN] Với Apache Kafka image, cần cấu hình JAAS/SCRAM bootstrap phù hợp từng version; lab giữ script này làm điểm thao tác có kiểm soát."
docker compose -f docker-compose.security.yml exec kafka-secure kafka-configs.sh --bootstrap-server localhost:19192 --alter --add-config 'SCRAM-SHA-512=[password=change-me-admin]' --entity-type users --entity-name admin || true
docker compose -f docker-compose.security.yml exec kafka-secure kafka-acls.sh --bootstrap-server localhost:19192 --add --allow-principal User:order-producer --operation Write --topic orders.v1 || true
echo "[SUCCESS] Đã chạy bootstrap ACL mẫu. Xem docs/security-model.md để hiểu least privilege."
