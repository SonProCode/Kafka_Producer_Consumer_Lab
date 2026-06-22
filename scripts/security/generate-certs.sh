#!/usr/bin/env bash
set -euo pipefail

OUT="configs/security/generated"
mkdir -p "${OUT}"

if [[ -f "${OUT}/broker.keystore.p12" ]]; then
  echo "[INFO] Certificate local đã tồn tại, bỏ qua sinh mới."
  exit 0
fi

echo "[INFO] Đang sinh local CA, broker certificate và client certificate cho profile security."
openssl req -new -x509 -days 365 -nodes -subj "/CN=kafka-lab-local-ca" -keyout "${OUT}/ca.key" -out "${OUT}/ca.crt"
openssl req -newkey rsa:2048 -nodes -keyout "${OUT}/broker.key" -out "${OUT}/broker.csr" -subj "/CN=localhost"
openssl x509 -req -in "${OUT}/broker.csr" -CA "${OUT}/ca.crt" -CAkey "${OUT}/ca.key" -CAcreateserial -out "${OUT}/broker.crt" -days 365 -sha256
openssl pkcs12 -export -in "${OUT}/broker.crt" -inkey "${OUT}/broker.key" -name broker -out "${OUT}/broker.keystore.p12" -password pass:changeit
keytool -importcert -noprompt -alias ca -file "${OUT}/ca.crt" -keystore "${OUT}/broker.truststore.p12" -storetype PKCS12 -storepass changeit

for user in admin order-producer fulfillment-consumer analytics-consumer readonly-auditor unauthorized-user; do
  openssl req -newkey rsa:2048 -nodes -keyout "${OUT}/${user}.key" -out "${OUT}/${user}.csr" -subj "/CN=${user}"
  openssl x509 -req -in "${OUT}/${user}.csr" -CA "${OUT}/ca.crt" -CAkey "${OUT}/ca.key" -CAcreateserial -out "${OUT}/${user}.crt" -days 365 -sha256
done

cat > "${OUT}/client-admin.properties" <<'EOF'
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="change-me-admin";
ssl.truststore.location=/etc/kafka/secrets/broker.truststore.p12
ssl.truststore.password=changeit
ssl.endpoint.identification.algorithm=
EOF

echo "[SUCCESS] Đã sinh certificate local. File nằm trong .gitignore, không commit private key hoặc secret."
