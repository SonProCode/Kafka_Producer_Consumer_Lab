# Kafka Operations Lab - Huong Dan Chay Chi Tiet Tu A Den Z

Tai lieu nay huong dan chay lab theo tung phan, tap trung vao thao tac, ket qua mong doi, cach doc output va cac doan lenh/code lien quan. Tai lieu khong lap lai ly thuyet Kafka co ban.

## 0. Muc Tieu Sau Khi Chay

Sau khi lam het lab, ban se co mot moi truong Kafka local gom 3 broker KRaft, Kafka UI, PostgreSQL idempotency store, optional monitoring, chaos, security va DR. Ban se thuc hanh cac tinh huong van hanh chinh: tao topic, produce/consume, consumer group, offset, lag, replication, ISR, broker failure, poison message, retention, compaction, benchmark, monitoring, ACL va MirrorMaker 2.

## 1. Kiem Tra Truoc Khi Chay

Yeu cau:

- Docker va Docker Compose plugin hoat dong.
- May local nen co toi thieu 6 GB RAM trong che do core.
- Cac port mac dinh chua bi dung: 18080, 19092, 29092, 39092, 15432.

Lenh kiem tra:

```bash
docker version
docker compose version
docker compose config
```

Ket qua mong doi:

- `docker version` in ra thong tin client/server.
- `docker compose version` in ra version cua Compose plugin.
- `docker compose config` render duoc cau hinh, khong bao loi YAML.

Neu port bi trung, sua `.env` sau khi copy tu `.env.example`.

## 2. Khoi Dong Core Lab

Lenh:

```bash
cd /home/sonth32/kafka-operations-lab
cp .env.example .env
make up
```

`make up` thuc hien 3 buoc:

```makefile
up:
	docker compose up -d --build
	./scripts/bootstrap/wait-for-kafka.sh
	./scripts/topics/create-topics.sh
```

Ket qua mong doi:

- Docker build thanh cong image `lab-cli`.
- Cac container `kafka-1`, `kafka-2`, `kafka-3`, `kafka-ui`, `postgres`, `lab-cli` chay.
- Script wait cho den khi Kafka san sang.
- Script topic tao cac topic bat buoc.

Kiem tra container:

```bash
docker compose ps
```

Doc nhanh ket qua:

- Cot `State` nen la `running` hoac `healthy`.
- Neu Kafka UI chua healthy ngay, doi them vai chuc giay roi chay lai.

Mo UI:

```text
http://localhost:18080
```

Trong UI, kiem tra:

- Cluster co 3 broker.
- Cac topic nhu `orders.v1`, `payments.v1`, `inventory.v1` da ton tai.
- Topic `orders.v1` co 6 partitions va replication factor 3.

## 3. Smoke Test Dau Tien

Lenh:

```bash
make smoke
```

Script dang chay:

```bash
#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "$0")/../helpers/env.sh"

broker_count="$(kafka_cli kafka-broker-api-versions.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" | grep -c 'id:')"
if [[ "${broker_count}" -lt 3 ]]; then
  echo "[ERROR] Broker khả dụng ít hơn 3. Hiện thấy: ${broker_count}."
  exit 1
fi

"$(dirname "$0")/../topics/create-topics.sh"

docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.producer.basic_producer \
  --bootstrap-server "${BOOTSTRAP_INTERNAL}" \
  --topic orders.v1 \
  --key smoke-order \
  --count 1

docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.consumer.basic_consumer \
  --bootstrap-server "${BOOTSTRAP_INTERNAL}" \
  --topic orders.v1 \
  --group smoke-group \
  --max-messages 1 \
  --timeout 15
```

Ket qua mong doi:

```text
[SUCCESS] Phat hien du 3 broker.
[SUCCESS] topic=orders.v1 partition=... offset=... key=smoke-order latency_ms=...
[EVENT] topic=orders.v1 partition=... offset=... key=smoke-order event_id=...
[SUCCESS] Kafka UI phan hoi tai http://localhost:18080.
[SUCCESS] Smoke test hoan tat.
```

Cach doc:

- Produce thanh cong khi co `topic`, `partition`, `offset`, `key`, `latency_ms`.
- Consume thanh cong khi co `[EVENT]` cung topic va key.
- Offset khac nhau la binh thuong vi topic co the da co message tu lan chay truoc.

## 4. Bootstrap, Metadata Va Broker Discovery

Lenh tren host:

```bash
python3 clients/common/metadata.py \
  --bootstrap-server localhost:19092,localhost:29092,localhost:39092 \
  --topic orders.v1
```

Lenh trong Docker network:

```bash
docker compose exec lab-cli kafka-metadata-quorum.sh \
  --bootstrap-server kafka-1:9092 \
  describe --status
```

Ket qua mong doi:

- Output co broker id 1, 2, 3.
- Co controller id.
- Topic `orders.v1` hien partition leader, replicas va ISR.

Cach doc:

- Neu metadata tra ve broker dia chi `kafka-1:9092` khi chay trong container la dung.
- Neu host client khong ket noi duoc, kiem tra advertised listener va ports `19092,29092,39092`.

## 5. Tao Va Describe Topic

Lenh:

```bash
make topics
```

Script tao topic chinh:

```bash
create_topic orders.v1 6 3
create_topic payments.v1 6 3
create_topic inventory.v1 6 3
create_topic fulfillment.v1 6 3
create_topic notifications.v1 3 3
create_topic dead-letter.orders.v1 3 3
create_topic order-state.v1 3 3 --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.1 --config delete.retention.ms=60000
create_topic audit.v1 3 3 --config cleanup.policy=delete --config retention.ms=86400000
create_topic retention-demo.v1 3 3 --config cleanup.policy=delete --config retention.ms=60000 --config segment.ms=15000 --config segment.bytes=1048576
create_topic large-message-demo.v1 1 3 --config max.message.bytes=1048576
```

Lenh describe rieng:

```bash
docker compose exec lab-cli kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --topic orders.v1
```

Ket qua mong doi:

```text
Topic: orders.v1 TopicId: ... PartitionCount: 6 ReplicationFactor: 3
Topic: orders.v1 Partition: 0 Leader: ... Replicas: 1,2,3 Isr: 1,2,3
```

Cach doc:

- `PartitionCount: 6`: topic co 6 partition.
- `ReplicationFactor: 3`: moi partition co 3 ban sao.
- `Leader`: broker dang nhan read/write cho partition do.
- `Replicas`: danh sach broker giu ban sao.
- `Isr`: replicas dang bat kip leader. Neu ISR thieu broker, can kiem tra broker/log.

## 6. Produce Message Co Key

Lenh:

```bash
python3 clients/producer/keyed_producer.py \
  --bootstrap-server localhost:19092,localhost:29092,localhost:39092 \
  --topic orders.v1 \
  --order-id order-42 \
  --count 10
```

Code can chu y trong producer co ban:

```python
producer = Producer({"bootstrap.servers": args.bootstrap_server, "client.id": "basic-producer"})

producer.produce(
    args.topic,
    key=args.key.encode("utf-8"),
    value=encode_event(event),
    headers=[("event_id", event["event_id"].encode("utf-8"))],
    callback=report,
)
producer.flush(args.timeout)
```

Ket qua mong doi:

```text
[SUCCESS] topic=orders.v1 partition=2 offset=15 key=order-42 latency_ms=8.31
[SUCCESS] topic=orders.v1 partition=2 offset=16 key=order-42 latency_ms=5.12
```

Cach doc:

- Cung key `order-42` thuong vao cung mot partition.
- Offset tang dan trong partition do.
- Neu callback bao loi, doc error type va kiem tra broker/ISR.

## 7. Produce Message Khong Key / Round Robin

Lenh:

```bash
python3 clients/producer/round_robin_producer.py \
  --bootstrap-server localhost:19092,localhost:29092,localhost:39092 \
  --topic orders.v1 \
  --count 30
```

Ket qua mong doi:

- Message duoc trai ra nhieu partition hon so voi keyed producer.
- Offset o tung partition tang rieng.

Cach doc:

- Dung Kafka UI vao topic `orders.v1`, tab Messages/Partitions de xem phan bo.
- Neu chi vao 1 partition, kiem tra producer config va count co qua it khong.

## 8. Consumer Co Ban

Lenh:

```bash
python3 clients/consumer/basic_consumer.py \
  --bootstrap-server localhost:19092,localhost:29092,localhost:39092 \
  --topic orders.v1 \
  --group basic-consumer-demo \
  --max-messages 5 \
  --timeout 15
```

Code can chu y:

```python
consumer = Consumer({
    "bootstrap.servers": args.bootstrap_server,
    "group.id": args.group,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True,
})
consumer.subscribe([args.topic])
msg = consumer.poll(args.timeout)
```

Ket qua mong doi:

```text
[EVENT] topic=orders.v1 partition=2 offset=15 key=order-42 event_id=...
```

Cach doc:

- `partition` va `offset` cho biet record nam o dau.
- `group` moi se doc tu `earliest` neu chua tung commit offset.
- Chay lai cung group co the khong thay message cu vi offset da commit.

## 9. Consumer Group Va Rebalance

Mo 3 terminal rieng:

```bash
python3 clients/consumer/group_consumer.py --topic orders.v1 --group lab-rebalance --client-id c1
python3 clients/consumer/group_consumer.py --topic orders.v1 --group lab-rebalance --client-id c2
python3 clients/consumer/group_consumer.py --topic orders.v1 --group lab-rebalance --client-id c3
```

Terminal khac produce load:

```bash
python3 clients/producer/burst_producer.py --topic orders.v1 --count 1000
```

Kiem tra group:

```bash
docker compose exec lab-cli kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --group lab-rebalance
```

Ket qua mong doi:

```text
GROUP          TOPIC      PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID
lab-rebalance  orders.v1  0          100             100             0    ...
```

Cach doc:

- `CURRENT-OFFSET`: offset group da commit.
- `LOG-END-OFFSET`: offset moi nhat cua partition.
- `LAG`: so record con ton.
- Dung 1 consumer thi consumer nhan nhieu partition.
- Dung 3 consumer thi partition duoc chia.
- Dung 7 consumer cho topic 6 partitions thi se co consumer idle.

## 10. Offset Commit Va Replay

Auto commit:

```bash
python3 clients/consumer/auto_commit_consumer.py --group auto-commit-demo
```

Manual commit:

```bash
python3 clients/consumer/manual_commit_consumer.py \
  --group manual-commit-demo \
  --max-messages 5
```

Crash truoc commit:

```bash
python3 clients/consumer/crash_before_commit_consumer.py --group crash-demo
```

Reset offset:

```bash
docker compose exec lab-cli kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:9092 \
  --reset-offsets \
  --group crash-demo \
  --topic orders.v1 \
  --to-earliest \
  --execute
```

Ket qua mong doi:

- Sau crash truoc commit, chay lai consumer co the thay message bi xu ly lai.
- Sau reset `--to-earliest`, group doc lai tu dau topic con du lieu.
- Sau reset `--to-latest`, group bo qua message cu va chi doc message moi.

Cach doc:

- Duplicate sau crash la ket qua mong doi trong lab nay.
- Khi reset offset bi tu choi, dung consumer trong group do truoc.

## 11. Replication, ISR Va Broker Failure

Describe topic:

```bash
docker compose exec lab-cli kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --topic orders.v1
```

Produce voi `acks=all`:

```bash
python3 clients/producer/acks_producer.py \
  --acks all \
  --topic orders.v1 \
  --count 20
```

Dung 1 broker:

```bash
docker compose stop kafka-3
./scripts/topics/describe-topics.sh
python3 clients/producer/acks_producer.py --acks all --topic orders.v1 --count 20
```

Dung them broker thu 2:

```bash
docker compose stop kafka-2
python3 clients/producer/acks_producer.py --acks all --topic orders.v1 --count 5
```

Khoi phuc:

```bash
docker compose start kafka-2 kafka-3
./scripts/bootstrap/wait-for-kafka.sh
./scripts/topics/describe-topics.sh
```

Ket qua mong doi:

- Khi dung 1 broker, ISR giam nhung produce `acks=all` van co the thanh cong neu con du `min.insync.replicas=2`.
- Khi dung 2 broker, produce co the fail voi loi dang `NotEnoughReplicas`.
- Khi start lai broker, ISR dan hoi phuc ve du broker.

Cach doc:

- Neu `Isr` chi con 1 broker, durability dang giam.
- Neu producer fail khi ISR thap, day la ket qua dung cua cau hinh an toan.

## 12. Idempotent Producer Va Retry

Lenh:

```bash
python3 clients/producer/acks_producer.py \
  --acks all \
  --idempotence \
  --count 1000
```

So sanh:

```bash
python3 clients/producer/acks_producer.py \
  --acks 1 \
  --count 1000
```

Restart broker trong luc produce:

```bash
docker compose restart kafka-1
```

Ket qua mong doi:

- Co the thay latency tang hoac mot so retry trong luc broker restart.
- Idempotent producer giup giam duplicate do retry o producer session.

Cach doc:

- Thanh cong la produce khong bi mat ket noi vinh vien va callback van tra offset.
- Neu fail hang loat, kiem tra broker con lai va ISR.

## 13. Poison Message Va Dead Letter Topic

Chay consumer poison message:

```bash
python3 clients/consumer/poison_message_consumer.py \
  --group poison-demo \
  --topic orders.v1
```

Produce du lieu mau:

```bash
python3 clients/producer/basic_producer.py \
  --topic orders.v1 \
  --key poison-order \
  --count 3
```

Kiem tra dead-letter topic:

```bash
docker compose exec lab-cli kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic dead-letter.orders.v1 \
  --from-beginning \
  --timeout-ms 10000 \
  --property print.key=true \
  --property print.offset=true
```

Ket qua mong doi:

- Message loi khong lam consumer bi ket vo han o mot offset.
- Record loi duoc day sang `dead-letter.orders.v1`.

Cach doc:

- Neu DLQ co record, doc key/event_id de truy vet message goc.
- Sau khi fix logic consumer, co the replay tu DLQ bang mot tool rieng.

## 14. Idempotent Consumer Voi PostgreSQL

Lenh:

```bash
python3 clients/consumer/idempotent_consumer.py \
  --group idempotent-demo \
  --topic orders.v1
```

Produce cung order:

```bash
python3 clients/producer/basic_producer.py \
  --topic orders.v1 \
  --key order-idempotent-1 \
  --count 3
```

Kiem tra PostgreSQL:

```bash
docker compose exec postgres psql -U lab -d lab -c "select * from processed_events limit 10;"
```

Ket qua mong doi:

- Event da xu ly duoc ghi vao bang idempotency.
- Neu event bi replay, consumer nhan dien da xu ly va bo qua side effect trung.

Cach doc:

- Bang idempotency la bang kiem soat duplicate o phia application.
- Kafka idempotent producer khong thay the duoc idempotency cua side effect ngoai Kafka.

## 15. Retention

Produce vao topic retention ngan:

```bash
python3 clients/producer/basic_producer.py \
  --topic retention-demo.v1 \
  --count 5
```

Consume ngay:

```bash
docker compose exec lab-cli kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic retention-demo.v1 \
  --from-beginning \
  --timeout-ms 10000
```

Doi retention:

```bash
sleep 90
```

Consume lai:

```bash
docker compose exec lab-cli kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic retention-demo.v1 \
  --from-beginning \
  --timeout-ms 10000
```

Ket qua mong doi:

- Lan dau thay message.
- Sau khi retention va segment cleanup chay, co the khong con thay message cu.

Cach doc:

- Neu message chua mat ngay sau 90 giay, cleanup chay bat dong bo. Doi them hoac xem topic config.

## 16. Compaction Va Tombstone

Mo console producer:

```bash
docker compose exec lab-cli kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic order-state.v1 \
  --property parse.key=true \
  --property key.separator=:
```

Nhap:

```text
order-1:CREATED
order-1:PAID
order-2:CREATED
order-1:
```

Consume:

```bash
docker compose exec lab-cli kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic order-state.v1 \
  --from-beginning \
  --timeout-ms 10000 \
  --property print.key=true
```

Ket qua mong doi:

- Truoc khi compaction chay, co the thay nhieu value cho cung key.
- Tombstone `order-1:` la record value null.
- Sau compaction, Kafka giu ban moi nhat theo key hoac tombstone trong khoang delete retention.

Cach doc:

- Compaction khong phai delete ngay lap tuc.
- Dung topic compacted cho state moi nhat, khong dung de audit day du.

## 17. Lag Va Slow Consumer

Chay slow consumer:

```bash
python3 clients/consumer/slow_consumer.py \
  --group slow-demo \
  --sleep-ms 2000
```

Produce burst:

```bash
python3 clients/producer/burst_producer.py \
  --count 10000 \
  --topic orders.v1
```

Kiem tra lag:

```bash
docker compose exec lab-cli kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --group slow-demo
```

Ket qua mong doi:

- `LAG` tang khi producer nhanh hon consumer.
- `LAG` giam dan neu consumer tiep tuc xu ly va khong co burst moi.

Cach doc:

- Lag cao o moi partition: consumer tong the cham.
- Lag cao o mot partition: co the co hot key hoac partition skew.
- Consumer nhieu hon partition khong giup tang throughput nua.

## 18. Benchmark

Lenh nhanh:

```bash
make benchmark
```

Lenh Kafka perf truc tiep:

```bash
docker compose exec lab-cli kafka-producer-perf-test.sh \
  --topic orders.v1 \
  --num-records 10000 \
  --record-size 512 \
  --throughput -1 \
  --producer-props bootstrap.servers=kafka-1:9092 acks=all compression.type=lz4
```

Ket qua mong doi:

```text
records sent, records/sec, MB/sec, avg latency, max latency, p50, p95, p99
```

Cach doc:

- `records/sec`: throughput.
- `MB/sec`: throughput theo byte.
- `p95/p99`: latency tail, quan trong hon avg khi co spike.
- So sanh giua `acks=1` va `acks=all`, `compression.type=none/lz4/zstd`, record size khac nhau.

## 19. Monitoring

Khoi dong:

```bash
make monitoring-up
```

Endpoints:

```text
Prometheus: http://localhost:9090
Grafana: http://localhost:3000
Kafka exporter: http://localhost:9308/metrics
```

Dang nhap Grafana:

```text
admin / admin
```

Kiem tra:

- Active brokers.
- Under replicated partitions.
- Consumer lag.
- Throughput produce/consume.

Dung lai monitoring:

```bash
make monitoring-down
```

Ket qua mong doi:

- Prometheus scrape duoc kafka exporter.
- Grafana co dashboard `Kafka Lab Overview`.

Cach doc:

- Under replicated partitions > 0 khi broker bi stop la dung.
- Sau khi broker phuc hoi, metric nen ve binh thuong.

## 20. Chaos Va Fault Injection

Khoi dong chaos tools:

```bash
make chaos-up
```

Stop mot broker:

```bash
./scripts/chaos/stop-one-broker.sh kafka-3
```

Restart leader cua mot partition:

```bash
./scripts/chaos/restart-leader-for-topic.sh orders.v1 0
```

Rollback network delay neu da add:

```bash
./scripts/chaos/rollback-network.sh
```

Dung chaos:

```bash
make chaos-down
```

Ket qua mong doi:

- Khi broker bi dung, topic describe cho thay leader/ISR thay doi.
- Producer/consumer co the tang latency tam thoi.
- Cluster van chay neu con du broker va ISR.

Cach doc:

- Loi tam thoi trong luc leader election la chap nhan duoc.
- Loi keo dai can xem logs Kafka va trang thai container.

## 21. Scale Them Broker

Khoi dong broker thu 4:

```bash
docker compose --profile scale \
  -f docker-compose.yml \
  -f docker-compose.scale.yml \
  up -d kafka-4
```

Kiem tra broker:

```bash
docker compose exec lab-cli kafka-broker-api-versions.sh \
  --bootstrap-server kafka-1:9092
```

Generate reassignment:

```bash
docker compose exec lab-cli kafka-reassign-partitions.sh \
  --bootstrap-server kafka-1:9092 \
  --generate \
  --topics-to-move-json-file /workspace/configs/kafka/topics-to-move.json \
  --broker-list "1,2,3,4"
```

Ket qua mong doi:

- Broker 4 hien trong metadata.
- Lenh generate in ra current assignment va proposed assignment.

Cach doc:

- Them broker khong tu dong chuyen partition cu.
- Can reassignment de can bang du lieu sang broker moi.

## 22. Security: TLS, SASL/SCRAM, ACL

Khoi dong security profile:

```bash
make security-up
```

Bootstrap user va ACL:

```bash
./scripts/security/bootstrap-users-acls.sh
```

List ACL:

```bash
docker compose exec lab-cli kafka-acls.sh \
  --bootstrap-server kafka-secure-1:9094 \
  --command-config /workspace/configs/security/generated/client-admin.properties \
  --list
```

Ket qua mong doi:

- Co users nhu `admin`, `order-producer`, `fulfillment-consumer`, `analytics-consumer`, `readonly-auditor`.
- ACL cho phep tung principal lam dung nhiem vu.

Cach doc:

- Producer user chi nen co Write topic can thiet.
- Consumer user can Read topic va Read group.
- User khong co ACL phu hop se bi authorization failed.

Dung security:

```bash
make security-down
```

## 23. Disaster Recovery Voi MirrorMaker 2

Khoi dong DR:

```bash
make dr-up
```

Produce message:

```bash
python3 clients/producer/basic_producer.py \
  --topic orders.v1 \
  --count 10
```

Verify replication:

```bash
./scripts/dr/verify-mm2.sh
```

Ket qua mong doi:

- Message tu primary duoc replicate sang secondary cluster.
- Script verify doc duoc topic/message phia DR.

Cach doc:

- Replication co do tre, khong phai backup point-in-time.
- Neu verify fail ngay lap tuc, doi MirrorMaker 2 bat kip roi chay lai.

Dung DR:

```bash
make dr-down
```

## 24. Verify Core Sau Moi Lan Thay Doi

Lenh:

```bash
make verify-core
```

Script kiem tra:

```bash
required_topics=(orders.v1 payments.v1 inventory.v1 fulfillment.v1 notifications.v1 dead-letter.orders.v1 order-state.v1 audit.v1 retention-demo.v1 large-message-demo.v1)

broker_count="$(kafka_cli kafka-broker-api-versions.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" | grep -c 'id:')"
[[ "${broker_count}" -ge 3 ]] || { echo "[ERROR] Broker khả dụng ít hơn 3."; exit 1; }

for topic in "${required_topics[@]}"; do
  topic_exists "${topic}" || { echo "[ERROR] Thiếu topic ${topic}."; exit 1; }
  desc="$(kafka_cli kafka-topics.sh --bootstrap-server "${BOOTSTRAP_INTERNAL}" --describe --topic "${topic}")"
  grep -q "ReplicationFactor: 3" <<<"${desc}" || exit 1
done
```

Ket qua mong doi:

```text
[SUCCESS] Core cluster dat cac kiem tra bat buoc.
```

Cach doc:

- Neu fail thieu topic: chay `make topics`.
- Neu fail broker: chay `docker compose ps` va `make logs`.
- Neu fail replication factor/ISR: kiem tra broker dang down hoac topic tao sai.

## 25. Logs Va Troubleshooting Nhanh

Xem logs:

```bash
make logs
```

Hoac:

```bash
docker compose logs -f --tail=200 kafka-1 kafka-2 kafka-3 kafka-ui
```

Kiem tra port:

```bash
docker compose ps
```

Kiem tra topic:

```bash
./scripts/topics/describe-topics.sh
```

Loi thuong gap va cach xu ly:

| Dau hieu | Nguyen nhan hay gap | Cach xu ly |
| --- | --- | --- |
| Kafka UI khong mo | Container chua san sang hoac port trung | `docker compose ps`, doi them, sua `.env` |
| Smoke fail broker < 3 | Broker chua start xong hoac crash | `make logs`, `docker compose restart kafka-1 kafka-2 kafka-3` |
| Producer timeout | ISR thieu, broker loi, network loi | Describe topic, xem `Isr`, xem logs |
| Consumer khong doc message cu | Group da commit offset | Dung group moi hoac reset offset |
| Lag tang lien tuc | Consumer xu ly cham hon producer | Scale consumer den gioi han partition, toi uu handler |
| Authorization failed | Sai principal/ACL trong security profile | List ACL, cap quyen dung topic/group |

## 26. Cleanup Va Reset

Dung core:

```bash
make down
```

Reset toan bo du lieu local:

```bash
make reset
```

Script reset:

```bash
docker compose -f docker-compose.yml \
  -f docker-compose.monitoring.yml \
  -f docker-compose.chaos.yml \
  -f docker-compose.scale.yml \
  -f docker-compose.dr.yml \
  down -v --remove-orphans

docker compose -f docker-compose.security.yml down -v --remove-orphans || true
```

Ket qua mong doi:

- Container lab bi xoa.
- Volume Kafka/PostgreSQL local bi xoa.
- Lan sau chay `make up` se bat dau moi.

## 27. Thu Tu Chay De Hoc Tron Ven

Thu tu de nghi:

1. `make up`
2. `make smoke`
3. Module metadata va describe topic.
4. Produce keyed va round robin.
5. Consumer co ban.
6. Consumer group va lag.
7. Offset commit va replay.
8. Replication/ISR va broker failure.
9. Poison message va DLQ.
10. Idempotent consumer.
11. Retention va compaction.
12. Benchmark.
13. Monitoring.
14. Chaos.
15. Scale.
16. Security.
17. DR.
18. `make verify-core`
19. `make down` hoac `make reset`

## 28. Checklist Ket Qua Cuoi Cung

Ban hoan thanh lab khi tu minh lam duoc cac viec sau:

- Khoi dong va dung Kafka cluster local bang Makefile.
- Tao, describe va doc topic config.
- Produce message co key va giai thich partition/offset trong output.
- Consume message bang group moi va group cu.
- Doc consumer lag bang `kafka-consumer-groups.sh`.
- Reset offset va giai thich vi sao message bi replay.
- Stop broker va giai thich thay doi leader/ISR.
- Giai thich khi nao `acks=all` fail trong lab.
- Day message loi sang dead-letter topic.
- Xem Kafka UI va Grafana de doc trang thai cluster.
- Chay security profile va kiem tra ACL.
- Chay DR profile va verify MirrorMaker 2.
- Cleanup moi truong ma khong de lai volume cu.
