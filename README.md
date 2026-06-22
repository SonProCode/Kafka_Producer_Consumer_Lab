# Kafka Operations Lab

Lab này mô phỏng một nền tảng event-driven e-commerce chạy Apache Kafka KRaft mode, không dùng ZooKeeper. Mục tiêu là giúp bạn thực hành broker, topic, partition, offset, replication, In-Sync Replicas - ISR (các replica đang bắt kịp leader), producer/consumer, consumer group, durability, lag, chaos, monitoring, security và Disaster Recovery - DR (khôi phục sau thảm họa).

> `acks=all` một mình không đủ để đảm bảo durability. Cần xét đồng thời `acks=all`, replication factor, `min.insync.replicas`, trạng thái ISR, disk và failure mode.

## Kiến trúc

```mermaid
flowchart LR
  P[Producer: order/payment/inventory] --> K1[kafka-1 broker+controller]
  P --> K2[kafka-2 broker+controller]
  P --> K3[kafka-3 broker+controller]
  K1 <-- KRaft metadata quorum --> K2
  K2 <-- KRaft metadata quorum --> K3
  K1 --> CG[Consumer groups: fulfillment, analytics, audit]
  K2 --> CG
  K3 --> CG
  CG --> PG[(PostgreSQL idempotency store)]
  UI[Kafka UI] --> K1
  UI --> K2
  UI --> K3
  PROM[Prometheus] --> EXP[Kafka exporter]
  GRAF[Grafana] --> PROM
  K1 --> MM2[MirrorMaker 2 - DR profile]
  MM2 --> DR[Secondary Kafka cluster]
```

## Quick Start

```bash
cp .env.example .env
docker compose up -d --build
./scripts/bootstrap/wait-for-kafka.sh
./scripts/topics/create-topics.sh
make smoke
```

Kafka UI: http://localhost:18080

Bootstrap servers từ host:

```text
localhost:19092,localhost:29092,localhost:39092
```

Bootstrap servers trong Docker network:

```text
kafka-1:9092,kafka-2:9092,kafka-3:9092
```

## Service

| Service | Mục đích | Port host |
| --- | --- | ---: |
| `kafka-1` | Broker + KRaft controller | 19092 |
| `kafka-2` | Broker + KRaft controller | 29092 |
| `kafka-3` | Broker + KRaft controller | 39092 |
| `kafka-ui` | UI quan sát cluster/topic/group | 18080 |
| `postgres` | Lưu idempotency cho consumer | 15432 |
| `lab-cli` | Kafka CLI tools và Python client | không expose |

## Profile

| Chế độ | Lệnh | RAM khuyến nghị | Mục đích |
| --- | --- | ---: | --- |
| Core cluster | `docker compose up -d` | Khoảng 6 GB | Topic, partition, replication, producer, consumer |
| Core + Monitoring | `docker compose --profile monitoring -f docker-compose.yml -f docker-compose.monitoring.yml up -d` | Khoảng 8 GB | Prometheus, Grafana, exporter |
| Core + Security | `make security-up` | Khoảng 8 GB | TLS, SASL/SCRAM, ACL |
| Core + DR | `docker compose --profile dr -f docker-compose.yml -f docker-compose.dr.yml up -d` | 10 GB trở lên | MirrorMaker 2 và secondary cluster |
| Scale | `docker compose --profile scale -f docker-compose.yml -f docker-compose.scale.yml up -d` | Khoảng 8 GB | Thêm `kafka-4` broker-only |
| Chaos | `make chaos-up` | Khoảng 6 GB | Toolbox fault injection |

## Topic Chính

| Topic | Partitions | RF | Mục đích |
| --- | ---: | ---: | --- |
| `orders.v1` | 6 | 3 | Sự kiện đơn hàng |
| `payments.v1` | 6 | 3 | Sự kiện thanh toán |
| `inventory.v1` | 6 | 3 | Sự kiện tồn kho |
| `fulfillment.v1` | 6 | 3 | Đóng gói/giao hàng |
| `notifications.v1` | 3 | 3 | Email/SMS/push |
| `dead-letter.orders.v1` | 3 | 3 | Poison message |
| `order-state.v1` | 3 | 3 | Compacted latest state |
| `audit.v1` | 3 | 3 | Audit immutable |
| `retention-demo.v1` | 3 | 3 | Retention ngắn |
| `large-message-demo.v1` | 1 | 3 | Demo `RecordTooLarge` |

## Lệnh Quan Trọng

```bash
make up
make topics
make smoke
make verify-core
make benchmark
make logs
make down
make reset
```

## Thứ Tự Học Đề Xuất

Đọc `LAB_GUIDE.md`, chạy Module 0 đến Module 9 trước. Sau đó bật profile optional cho monitoring, chaos, scale, security và DR.

## Cấu Hình Safety Mặc Định

Core cluster dùng `default.replication.factor=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`, `auto.create.topics.enable=false`. Đây là cấu hình lấy cảm hứng từ production nhưng được đơn giản hóa cho local. Production thật cần tách broker/controller, sizing disk, rack awareness, TLS/SASL đầy đủ, backup/DR độc lập và alerting nghiêm túc.

## Hạn Chế Local Lab

Benchmark trên Docker local không phải capacity benchmark production. Monitoring mặc định dùng Kafka exporter nên chưa có toàn bộ JVM heap, GC pause và request latency như JMX exporter gắn trực tiếp vào broker. Profile DR dùng secondary cluster nhỏ để học cơ chế, không đại diện thiết kế DR hoàn chỉnh.

## Cảnh Báo Security

Không commit `.env`, certificate private key, truststore/keystore hoặc password thật. SASL/PLAIN hoặc SCRAM không có TLS là không an toàn cho production. JMX không được expose công khai.

## Tài Liệu

- `LAB_GUIDE.md`: bài lab theo module.
- `OPERATIONS_RUNBOOK.md`: runbook incident theo góc nhìn SRE.
- `CHEATSHEET.md`: Kafka CLI command thường dùng.
- `TROUBLESHOOTING.md`: lỗi thường gặp.
- `docs/`: kiến trúc, thiết kế topic, capacity planning, security, incident, production notes.
