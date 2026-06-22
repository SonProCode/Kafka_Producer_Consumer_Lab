SHELL := /usr/bin/env bash
COMPOSE := docker compose
BOOTSTRAP ?= localhost:19092,localhost:29092,localhost:39092

.PHONY: up down reset logs topics smoke verify-core lab-01 lab-02 lab-03 benchmark monitoring-up monitoring-down chaos-up chaos-down security-up security-down dr-up dr-down

up:
	$(COMPOSE) up -d --build
	./scripts/bootstrap/wait-for-kafka.sh
	./scripts/topics/create-topics.sh

down:
	$(COMPOSE) down

reset:
	./scripts/cleanup/reset.sh

logs:
	$(COMPOSE) logs -f --tail=200 kafka-1 kafka-2 kafka-3 kafka-ui

topics:
	./scripts/topics/create-topics.sh
	./scripts/topics/describe-topics.sh

smoke:
	./scripts/verification/smoke.sh

verify-core:
	./scripts/verification/verify-core.sh

lab-01:
	docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.common.metadata --bootstrap-server "kafka-1:9092,kafka-2:9092,kafka-3:9092"

lab-02:
	docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.producer.keyed_producer --bootstrap-server "kafka-1:9092,kafka-2:9092,kafka-3:9092" --topic orders.v1 --order-id order-lab-02 --count 6
	docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.producer.round_robin_producer --bootstrap-server "kafka-1:9092,kafka-2:9092,kafka-3:9092" --topic orders.v1 --count 12

lab-03:
	@echo "[INFO] Chạy 3 terminal riêng với group-consumer để quan sát rebalance:"
	@echo "python3 clients/consumer/group_consumer.py --bootstrap-server '$(BOOTSTRAP)' --topic orders.v1 --group lab-rebalance"

benchmark:
	./scripts/benchmarks/run-burst.sh

monitoring-up:
	$(COMPOSE) --profile monitoring -f docker-compose.yml -f docker-compose.monitoring.yml up -d

monitoring-down:
	$(COMPOSE) --profile monitoring -f docker-compose.yml -f docker-compose.monitoring.yml down

chaos-up:
	$(COMPOSE) --profile chaos -f docker-compose.yml -f docker-compose.chaos.yml up -d

chaos-down:
	$(COMPOSE) --profile chaos -f docker-compose.yml -f docker-compose.chaos.yml down

security-up:
	./scripts/security/generate-certs.sh
	$(COMPOSE) --profile security -f docker-compose.security.yml up -d

security-down:
	$(COMPOSE) --profile security -f docker-compose.security.yml down

dr-up:
	$(COMPOSE) --profile dr -f docker-compose.yml -f docker-compose.dr.yml up -d

dr-down:
	$(COMPOSE) --profile dr -f docker-compose.yml -f docker-compose.dr.yml down
