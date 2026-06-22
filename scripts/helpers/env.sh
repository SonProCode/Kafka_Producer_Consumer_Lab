#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_INTERNAL="${BOOTSTRAP_INTERNAL:-kafka-1:9092,kafka-2:9092,kafka-3:9092}"
BOOTSTRAP_HOST="${BOOTSTRAP_HOST:-localhost:19092,localhost:29092,localhost:39092}"
CLI_CONTAINER="${CLI_CONTAINER:-lab-cli}"

kafka_cli() {
  docker compose exec -T "${CLI_CONTAINER}" "$@"
}

topic_exists() {
  local topic="$1"
  kafka_cli kafka-topics.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" --list | grep -qx "${topic}"
}
