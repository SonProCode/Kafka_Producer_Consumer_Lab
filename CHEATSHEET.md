# Kafka CLI Cheatsheet

Đặt biến:

```bash
BOOTSTRAP=kafka-1:9092,kafka-2:9092,kafka-3:9092
```

Chạy trong toolbox:

```bash
docker compose exec lab-cli bash
```

## Broker Và Metadata

List broker:

```bash
kafka-broker-api-versions.sh --bootstrap-server $BOOTSTRAP
```

Ý nghĩa: xác nhận broker phản hồi metadata. Chú ý `id`, host và version. Dùng khi nghi broker chết hoặc advertised listener sai.

KRaft quorum:

```bash
kafka-metadata-quorum.sh --bootstrap-server $BOOTSTRAP describe --status
```

Ý nghĩa: xem controller quorum. Chú ý leader, voters, high watermark. Dùng khi KRaft controller không ổn định.

## Topic

Create topic:

```bash
kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --topic orders.v1 --partitions 6 --replication-factor 3
```

List topic:

```bash
kafka-topics.sh --bootstrap-server $BOOTSTRAP --list
```

Describe topic:

```bash
kafka-topics.sh --bootstrap-server $BOOTSTRAP --describe --topic orders.v1
```

Chú ý `Leader`, `Replicas`, `Isr`. Dùng để phát hiện UnderReplicatedPartitions và offline leader.

Delete topic:

```bash
kafka-topics.sh --bootstrap-server $BOOTSTRAP --delete --topic test-topic
```

Alter topic config:

```bash
kafka-configs.sh --bootstrap-server $BOOTSTRAP --entity-type topics --entity-name retention-demo.v1 --alter --add-config retention.ms=60000
```

Describe Kafka configs:

```bash
kafka-configs.sh --bootstrap-server $BOOTSTRAP --entity-type brokers --entity-name 1 --describe
```

## Producer Và Consumer CLI

Produce:

```bash
kafka-console-producer.sh --bootstrap-server $BOOTSTRAP --topic orders.v1 --property parse.key=true --property key.separator=:
```

Consume:

```bash
kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic orders.v1 --from-beginning --property print.key=true --property print.offset=true --timeout-ms 10000
```

Producer performance:

```bash
kafka-producer-perf-test.sh --topic orders.v1 --num-records 100000 --record-size 512 --throughput -1 --producer-props bootstrap.servers=$BOOTSTRAP acks=all compression.type=lz4
```

Consumer performance:

```bash
kafka-consumer-perf-test.sh --bootstrap-server $BOOTSTRAP --topic orders.v1 --messages 100000
```

## Consumer Group

Describe lag:

```bash
kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --describe --group fulfillment-service
```

Members:

```bash
kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --members --group fulfillment-service
```

State:

```bash
kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --state --group fulfillment-service
```

Reset offset:

```bash
kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --reset-offsets --group fulfillment-service --topic orders.v1 --to-earliest --execute
kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --reset-offsets --group fulfillment-service --topic orders.v1 --to-latest --execute
kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --reset-offsets --group fulfillment-service --topic orders.v1 --to-datetime 2026-06-22T00:00:00.000 --execute
```

Chú ý: reset offset khi group đang chạy có thể bị từ chối hoặc gây replay bất ngờ.

## Log Directory Và Reassignment

Xem log directories:

```bash
kafka-log-dirs.sh --bootstrap-server $BOOTSTRAP --describe
```

Generate reassignment:

```bash
kafka-reassign-partitions.sh --bootstrap-server $BOOTSTRAP --generate --topics-to-move-json-file /workspace/configs/kafka/topics-to-move.json --broker-list "1,2,3,4"
```

Execute reassignment:

```bash
kafka-reassign-partitions.sh --bootstrap-server $BOOTSTRAP --execute --reassignment-json-file /workspace/configs/kafka/reassignment.json
```

Verify:

```bash
kafka-reassign-partitions.sh --bootstrap-server $BOOTSTRAP --verify --reassignment-json-file /workspace/configs/kafka/reassignment.json
```

Preferred leader election nếu version hỗ trợ:

```bash
kafka-leader-election.sh --bootstrap-server $BOOTSTRAP --election-type preferred --all-topic-partitions
```

## ACL

List ACL:

```bash
kafka-acls.sh --bootstrap-server localhost:19192 --command-config configs/security/generated/client-admin.properties --list
```

Add ACL:

```bash
kafka-acls.sh --bootstrap-server localhost:19192 --command-config configs/security/generated/client-admin.properties --add --allow-principal User:order-producer --operation Write --topic orders.v1
```

Remove ACL:

```bash
kafka-acls.sh --bootstrap-server localhost:19192 --command-config configs/security/generated/client-admin.properties --remove --allow-principal User:order-producer --operation Write --topic orders.v1
```

## Docker Và Monitoring

Container logs:

```bash
docker compose logs -f --tail=200 kafka-1 kafka-2 kafka-3
```

Resource usage:

```bash
docker stats kafka-1 kafka-2 kafka-3 kafka-ui
```

Endpoints:

```text
Kafka UI: http://localhost:18080
Prometheus: http://localhost:9090
Grafana: http://localhost:3000
Kafka exporter: http://localhost:9308/metrics
```
