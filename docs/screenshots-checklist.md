# Screenshots Checklist

| Screenshot | Module | Command tạo bằng chứng | Cần nhìn thấy | Ý nghĩa kỹ thuật |
| --- | --- | --- | --- | --- |
| Cluster healthy | 0 | `docker compose ps` | 3 broker healthy | KRaft cluster sẵn sàng |
| Topic leader/replica/ISR | 2 | `kafka-topics.sh --describe --topic orders.v1` | Leader, Replicas, Isr | Replication hoạt động |
| Consumer group assignment | 3 | `kafka-consumer-groups.sh --members --group lab-rebalance` | Member và assignment | Partition chia cho consumer |
| Lag tăng rồi giảm | 8 | `kafka-consumer-groups.sh --describe --group slow-demo` | LAG tăng rồi giảm | Backpressure/catch-up |
| Rebalance khi consumer fail | 3 | Log `group_consumer.py` | `REBALANCE` revoke/assign | Group coordinator hoạt động |
| Leader election khi broker fail | 5 | `./scripts/chaos/restart-leader-for-topic.sh orders.v1 0` | Leader đổi | Failover leader |
| `acks=all` fail khi ISR thấp | 5 | Stop hai broker rồi chạy `acks_producer.py` | `NotEnoughReplicas` | `min.insync.replicas` bảo vệ durability |
| Retention deletion | 7 | Consume `retention-demo.v1` sau 90s | Record cũ biến mất | Retention xóa dữ liệu cũ |
| Compaction behavior | 7 | Produce nhiều value cùng key và tombstone | Latest state/tombstone | Compaction bất đồng bộ |
| Grafana dashboard | 10 | `make monitoring-up` | Kafka overview | Monitoring |
| ACL deny | 13 | User `unauthorized-user` produce | Authorization error | Least privilege |
| Partition reassignment | 12 | `kafka-reassign-partitions.sh --verify` | Complete | Move replica an toàn |
| MirrorMaker replication | 14 | `./scripts/dr/verify-mm2.sh` | Record ở secondary | DR replication |
| Idempotent consumer skip duplicate | 4/6 | `idempotent_consumer.py` | `[SKIP] Duplicate` | Application idempotency |
| DLT nhận poison message | 8/11 | `poison_message_consumer.py` | Record ở `dead-letter.orders.v1` | Poison không block partition |
