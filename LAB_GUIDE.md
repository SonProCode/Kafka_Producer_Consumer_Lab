# Lab Guide

Tài liệu này dùng tiếng Việt cho giải thích và giữ nguyên tên command, topic, metric bằng tiếng Anh. Các thuật ngữ đầu tiên: Consumer lag (độ trễ tiêu thụ), In-Sync Replicas - ISR (các replica đang bắt kịp leader), Leader election (bầu leader mới), Bootstrap server (điểm kết nối ban đầu để client lấy metadata).

## Module 0 - Kiểm Tra Môi Trường

Mục tiêu: xác minh Docker, Compose, 3 broker KRaft, Kafka UI, topic bootstrap và flow producer/consumer.

Lệnh:

```bash
docker compose config
docker compose up -d --build
docker compose ps
docker compose logs kafka-1
make smoke
```

Kết quả mong đợi: `kafka-1`, `kafka-2`, `kafka-3` healthy; Kafka UI mở được tại `http://localhost:18080`; `make smoke` produce và consume được message keyed. Quan sát Kafka UI mục Brokers và Topics. Qua CLI, chạy `docker compose exec lab-cli kafka-broker-api-versions.sh --bootstrap-server kafka-1:9092`.

Cleanup: `make down`. Reset hoàn toàn: `make reset`.

Lỗi thường gặp: port 19092/29092/39092/8080 đã bị dùng; Docker thiếu RAM; build `lab-cli` không tải được Kafka archive do mạng.

## Module 1 - Cluster Metadata Và Broker Discovery

Mục tiêu: hiểu Bootstrap server (điểm vào metadata), broker discovery và advertised listener.

Lệnh:

```bash
docker compose exec -T -e PYTHONPATH=/workspace lab-cli python -m clients.common.metadata --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 --topic orders.v1
docker compose exec lab-cli kafka-metadata-quorum.sh --bootstrap-server kafka-1:9092 describe --status
```

Ghi chú: các Python client của lab đã được cài dependency trong container `lab-cli`. Nếu chạy trực tiếp trên host bằng `python3 clients/...`, host cần cài `requirements.txt`; riêng `clients/common/metadata.py` có fallback tự chạy lại trong `lab-cli` khi thiếu `confluent_kafka`.

Lý thuyết: client kết nối bootstrap server để lấy metadata, biết broker nào là leader của partition, rồi producer/consumer kết nối đến broker leader. Load balancer generic không thay thế hoàn toàn advertised listener vì Kafka metadata trả về địa chỉ broker cụ thể mà client phải reach được.

Thành công khi output có broker id, controller id, leader, replicas và ISR.

## Module 2 - Topic, Partition, Offset Và Ordering

Mục tiêu: tạo/list/describe topic, produce keyed/null-key, xem offset tăng, chứng minh ordering chỉ trong partition.

Lệnh:

```bash
./scripts/topics/create-topics.sh
docker compose exec lab-cli kafka-topics.sh --bootstrap-server kafka-1:9092 --list
docker compose exec lab-cli kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic orders.v1
python3 clients/producer/keyed_producer.py --topic orders.v1 --order-id order-42 --count 10
python3 clients/producer/round_robin_producer.py --topic orders.v1 --count 30
```

Quan sát: cùng `order_id` thường route vào cùng partition; offset tăng trong partition đó. Null key phân bố theo partitioner. Kafka chỉ đảm bảo thứ tự trong một partition, không có total ordering tuyệt đối trên topic nhiều partition.

## Module 3 - Consumer Group Và Rebalance

Mục tiêu: quan sát assignment với 1, 3, 6, 7 consumer và rebalance khi consumer chết/tham gia.

Lệnh mở nhiều terminal:

```bash
python3 clients/consumer/group_consumer.py --topic orders.v1 --group lab-rebalance --client-id c1
python3 clients/consumer/group_consumer.py --topic orders.v1 --group lab-rebalance --client-id c2
python3 clients/consumer/group_consumer.py --topic orders.v1 --group lab-rebalance --client-id c3
python3 clients/producer/burst_producer.py --topic orders.v1 --count 1000
docker compose exec lab-cli kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --describe --group lab-rebalance
docker compose exec lab-cli kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --members --group lab-rebalance
docker compose exec lab-cli kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --state --group lab-rebalance
```

Kết luận bắt buộc: một partition tại cùng thời điểm chỉ assign cho một consumer trong cùng group; một consumer có thể nhận nhiều partition; consumer nhiều hơn partition không làm tăng throughput; rebalance gây gián đoạn tạm thời; cooperative sticky assignment giảm lượng partition bị revoke/reassign so với eager rebalance.

## Module 4 - Offset Commit Và Delivery Semantics

Mục tiêu: auto commit, manual commit, crash trước commit, replay, reset offset, group độc lập.

Lệnh:

```bash
python3 clients/consumer/auto_commit_consumer.py --group auto-commit-demo
python3 clients/consumer/manual_commit_consumer.py --group manual-commit-demo --max-messages 5
python3 clients/consumer/crash_before_commit_consumer.py --group crash-demo
docker compose exec lab-cli kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --reset-offsets --group crash-demo --topic orders.v1 --to-earliest --execute
docker compose exec lab-cli kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --reset-offsets --group crash-demo --topic orders.v1 --to-latest --execute
```

At-most-once: commit trước side effect, có nguy cơ mất dữ liệu. At-least-once: process trước commit, có nguy cơ duplicate. Exactly-once semantics (ngữ nghĩa đúng một lần) có phạm vi nhất định trong Kafka, không tự động đúng một lần với database, REST API, payment gateway. Offset nằm trong `__consumer_offsets`.

## Module 5 - Replication, ISR Và Durable Producer

Mục tiêu: kiểm chứng RF=3, `min.insync.replicas=2`, `acks=all`, ISR shrink/recover, leader election.

Lệnh:

```bash
docker compose exec lab-cli kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic orders.v1
python3 clients/producer/acks_producer.py --acks all --topic orders.v1 --count 20
docker compose stop kafka-3
./scripts/topics/describe-topics.sh
python3 clients/producer/acks_producer.py --acks all --topic orders.v1 --count 20
docker compose stop kafka-2
python3 clients/producer/acks_producer.py --acks all --topic orders.v1 --count 5
docker compose start kafka-2 kafka-3
./scripts/bootstrap/wait-for-kafka.sh
./scripts/chaos/restart-leader-for-topic.sh orders.v1 0
```

Kết quả: khi còn ít nhất 2 ISR, `acks=all` vẫn ghi được. Khi ISR thấp hơn `min.insync.replicas=2`, producer có thể gặp `NotEnoughReplicas` hoặc `NotEnoughReplicasAfterAppend`. Không hard-code leader; script tự phát hiện leader.

## Module 6 - Idempotent Producer, Retry Và Duplicate Risk

Lệnh:

```bash
python3 clients/producer/acks_producer.py --acks all --idempotence --count 1000
python3 clients/producer/acks_producer.py --acks 1 --count 1000
docker compose restart kafka-1
```

Idempotent producer giảm duplicate do retry trong producer session, nhưng không giải quyết duplicate end-to-end. Application idempotency vẫn cần ở consumer hoặc database.

## Module 7 - Retention, Segment Và Compaction

Retention:

```bash
python3 clients/producer/basic_producer.py --topic retention-demo.v1 --count 5
docker compose exec lab-cli kafka-console-consumer.sh --bootstrap-server kafka-1:9092 --topic retention-demo.v1 --from-beginning --timeout-ms 10000
sleep 90
docker compose exec lab-cli kafka-console-consumer.sh --bootstrap-server kafka-1:9092 --topic retention-demo.v1 --from-beginning --timeout-ms 10000
```

Offset không reset khi dữ liệu bị retention xóa. Retention là consumer catch-up SLA.

Compaction:

```bash
docker compose exec lab-cli kafka-console-producer.sh --bootstrap-server kafka-1:9092 --topic order-state.v1 --property parse.key=true --property key.separator=:
# nhập order-1:CREATED, order-1:PAID, order-1:
```

Tombstone là record có value null. Compaction chạy bất đồng bộ; `delete.retention.ms` quyết định tombstone được giữ bao lâu.

## Module 8 - Lag, Backpressure Và Overload Consumer

Lệnh:

```bash
python3 clients/consumer/slow_consumer.py --group slow-demo --sleep-ms 2000
python3 clients/producer/burst_producer.py --count 10000 --topic orders.v1
docker compose exec lab-cli kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --describe --group slow-demo
```

| Dấu hiệu | Nguyên nhân khả dĩ | Lệnh kiểm tra | Hành động an toàn đầu tiên |
| --- | --- | --- | --- |
| Lag tăng liên tục | Consumer xử lý chậm hơn producer | Describe consumer group, CPU, logs | Scale consumer đến giới hạn partition hoặc tối ưu xử lý |
| Một partition lag cao | Hot key hoặc partition skew | Per-partition lag | Kiểm tra thiết kế key |
| Rebalance liên tục | Consumer crash, xử lý lâu, heartbeat/poll sai | Group state, logs | Giảm batch hoặc tách xử lý async |
| Xử lý duplicate | Crash trước commit | Offset, application logs | Dùng manual commit và idempotency |
| Producer timeout | ISR thiếu, broker chậm, network lỗi | Topic describe, broker logs | Kiểm tra ISR trước khi tăng retry |

## Module 9 - Benchmark Throughput Và Latency

```bash
make benchmark
docker compose exec lab-cli kafka-producer-perf-test.sh --producer.config /dev/null --topic orders.v1 --num-records 10000 --record-size 512 --throughput -1 --producer-props bootstrap.servers=kafka-1:9092 acks=all compression.type=lz4
```

So sánh `acks=1`/`acks=all`, `none`/`lz4`/`zstd`, batch nhỏ/lớn, `linger.ms=0`/non-zero, 1 partition/6 partition, payload nhỏ/lớn. Thu thập records/sec, MB/sec, p50/p95/p99, lag, CPU, disk I/O, network I/O, ISR state. Benchmark local Docker không phải production capacity benchmark.

## Module 10 - Monitoring Và Alerting

```bash
make monitoring-up
```

Prometheus: http://localhost:9090. Grafana: http://localhost:3000, user/pass `admin/admin`. Dashboard có active brokers, under-replicated partitions, consumer lag và ghi chú về JMX. Production không expose JMX công khai vì JMX có bề mặt tấn công và có thể lộ thông tin vận hành nhạy cảm.

## Module 11 - Chaos Và Fault Injection

```bash
make chaos-up
./scripts/chaos/stop-one-broker.sh kafka-3
docker compose start kafka-3
./scripts/chaos/restart-leader-for-topic.sh orders.v1 0
```

Mỗi scenario có rollback. Không chạy lệnh phá host network, host disk hoặc firewall.

## Module 12 - Scale Và Partition Reassignment

```bash
docker compose --profile scale -f docker-compose.yml -f docker-compose.scale.yml up -d kafka-4
docker compose exec lab-cli kafka-broker-api-versions.sh --bootstrap-server kafka-1:9092
docker compose exec lab-cli kafka-reassign-partitions.sh --bootstrap-server kafka-1:9092 --generate --topics-to-move-json-file /workspace/configs/kafka/topics-to-move.json --broker-list "1,2,3,4"
```

Tăng partition không redistribute record cũ và có thể đổi key-to-partition mapping cho event mới. Partition count là quyết định về scale, ordering, metadata overhead và consumer parallelism.

## Module 13 - Security: TLS, SASL/SCRAM Và ACL

```bash
make security-up
./scripts/security/bootstrap-users-acls.sh
```

Principal: `admin`, `order-producer`, `fulfillment-consumer`, `analytics-consumer`, `readonly-auditor`, `unauthorized-user`. ACL cần least privilege. Không dùng một user admin cho toàn bộ application. SASL/PLAIN không có TLS là không an toàn cho production.

## Module 14 - Disaster Recovery Với MirrorMaker 2

```bash
make dr-up
python3 clients/producer/basic_producer.py --topic orders.v1 --count 10
./scripts/dr/verify-mm2.sh
```

RPO là lượng dữ liệu có thể mất; RTO là thời gian khôi phục. Replication không giống point-in-time backup. Profile này là DR learning lab, không phải DR production hoàn chỉnh.
