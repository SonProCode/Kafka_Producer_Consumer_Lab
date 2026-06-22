# Operations Runbook

Runbook này ưu tiên incident response an toàn. Không tăng retry, không reset offset, không restart hàng loạt broker trước khi hiểu trạng thái ISR, lag và lỗi.

## 1. Consumer Lag Tăng Liên Tục

Dấu hiệu: `LAG` tăng trong `kafka-consumer-groups.sh --describe`.
Ảnh hưởng: dữ liệu xử lý trễ, SLA catch-up bị đe dọa.
Không nên làm ngay: reset offset về latest để “hết lag” nếu chưa có quyết định mất dữ liệu.
Năm lệnh đầu tiên:

```bash
kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --describe --group fulfillment-service
kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --members --group fulfillment-service
docker compose logs --tail=200 kafka-1
docker stats
kafka-topics.sh --bootstrap-server $BOOTSTRAP --describe --topic orders.v1
```

Diễn giải: lag đều mọi partition thường là consumer xử lý chậm; lag lệch một partition thường là hot key. Mitigation ít rủi ro: scale consumer đến tối đa số partition, giảm work sync, tăng batch hợp lý. Lâu dài: tối ưu xử lý, thiết kế key, tách workload. Xác minh: lag giảm ổn định và group state `Stable`.

## 2. Một Partition Hot Và Lag Cao

Dấu hiệu: một partition lag cao bất thường. Ảnh hưởng: ordering của key hot bị chậm. Không nên làm ngay: tăng partition bừa bãi vì record cũ không tự redistribute và key mapping event mới có thể đổi. Lệnh: describe group, describe topic, sample key từ consumer logs, chạy `round_robin_producer`, xem CPU consumer. Mitigation: giảm hot key, shard key có kiểm soát, tách topic. Xác minh: lag theo partition cân bằng hơn.

## 3. Producer Timeout Hoặc `NotEnoughReplicas`

Dấu hiệu: delivery report lỗi `NotEnoughReplicas`, `NotEnoughReplicasAfterAppend`, timeout. Ảnh hưởng: write fail với `acks=all`. Không nên làm ngay: hạ `acks` xuống `1` trong production incident nếu chưa chấp nhận risk mất dữ liệu. Lệnh:

```bash
kafka-topics.sh --bootstrap-server $BOOTSTRAP --describe --topic orders.v1
docker compose ps
docker compose logs --tail=200 kafka-1 kafka-2 kafka-3
kafka-broker-api-versions.sh --bootstrap-server $BOOTSTRAP
kafka-log-dirs.sh --bootstrap-server $BOOTSTRAP --describe
```

Mitigation: khôi phục broker/ISR, giảm traffic tạm thời, kiểm tra disk/network. Lâu dài: capacity, rack awareness, alert ISR. Xác minh: ISR đủ 2+ và producer `acks=all` thành công.

## 4. Under-Replicated Partitions

Dấu hiệu: topic describe có ISR thiếu replica. Ảnh hưởng: durability giảm, failover risk tăng. Không nên làm ngay: restart tất cả broker. Kiểm tra broker chết, disk full, network, log broker, reassignment. Mitigation: khởi động broker lỗi, giảm load, kiểm tra disk. Xác minh: ISR trở lại đủ replica.

## 5. Một Broker Chết

Dấu hiệu: container unhealthy/down, broker id mất khỏi metadata. Ảnh hưởng: leader election, ISR shrink. Không nên làm ngay: xóa volume. Kiểm tra `docker compose ps`, logs, disk, broker API, topic describe. Mitigation: `docker compose start kafka-X` hoặc restart broker đó. Xác minh: broker xuất hiện lại, ISR expand.

## 6. Broker Leader Của Partition Quan Trọng Chết

Dấu hiệu: leader thay đổi hoặc partition tạm unavailable. Ảnh hưởng: produce/fetch bị retry. Không nên bật `unclean.leader.election.enable=true` vội. Lệnh: `kafka-topics.sh --describe`, logs producer, broker logs, metadata quorum, consumer group. Mitigation: chờ clean leader election hoặc khôi phục broker. Xác minh: leader mới, ISR đủ, producer retry thành công.

## 7. ISR Không Recover Sau Broker Restart

Dấu hiệu: broker up nhưng ISR thiếu lâu. Ảnh hưởng: `acks=all` risk fail nếu thêm sự cố. Không nên xóa log dir. Kiểm tra broker logs, log dirs, network, disk I/O, topic describe. Mitigation: giảm traffic, kiểm tra replica fetcher, restart đúng broker nếu cần. Lâu dài: disk/network capacity.

## 8. Disk Usage Tăng Nhanh Vì Retention

Dấu hiệu: volume Kafka lớn nhanh. Ảnh hưởng: broker chết hoặc offline partition. Không nên delete file log thủ công. Kiểm tra `kafka-log-dirs.sh`, topic configs, produce rate, Docker volume usage, retention. Mitigation: giảm retention topic ít quan trọng, tăng disk, throttle producer. Xác minh: disk usage ổn định.

## 9. Quá Nhiều Partition Gây Metadata Overhead

Dấu hiệu: controller chậm, create topic/metadata chậm, heap tăng. Ảnh hưởng: toàn cluster chậm. Không nên tăng partition để chữa mọi throughput problem. Kiểm tra số topic/partition, controller logs, heap/CPU, metadata quorum, request latency. Mitigation: dừng tạo topic/partition mới, consolidate topic. Lâu dài: partition capacity model.

## 10. Consumer Rebalance Liên Tục

Dấu hiệu: logs `REBALANCE` liên tục, group state không stable. Ảnh hưởng: throughput giảm. Không nên scale thêm consumer mù quáng. Kiểm tra group state, logs consumer, `max.poll.interval.ms`, heartbeat, crash loop. Mitigation: giảm batch, xử lý async, tăng poll interval có kiểm soát. Xác minh: group `Stable`.

## 11. Duplicate Business Processing

Dấu hiệu: cùng `event_id` xử lý nhiều lần. Ảnh hưởng: double charge, double email, sai tồn kho. Không nên chỉ dựa vào idempotent producer. Kiểm tra offset commit, crash logs, event_id store, consumer group. Mitigation: manual commit sau xử lý và idempotency store. Xác minh: duplicate bị `[SKIP]`.

## 12. Poison Message Block Partition

Dấu hiệu: consumer retry cùng offset mãi. Ảnh hưởng: partition đứng. Không nên skip offset thủ công nếu chưa lưu bằng chứng. Kiểm tra logs, message payload, group lag, DLT. Mitigation: retry giới hạn rồi đưa vào `dead-letter.orders.v1`. Xác minh: partition tiếp tục tiến, DLT có record và reason.

## 13. ACL Chặn Application

Dấu hiệu: `TopicAuthorizationException`, `GroupAuthorizationException`. Ảnh hưởng: app không produce/consume. Không nên cấp `admin` cho app. Kiểm tra principal, ACL list, command config, topic/group name, broker authorizer logs. Mitigation: thêm quyền tối thiểu. Xác minh: user trái phép vẫn deny, user đúng quyền chạy được.

## 14. TLS/SASL Authentication Lỗi

Dấu hiệu: `SaslAuthenticationException`, SSL handshake fail. Ảnh hưởng: client không kết nối. Không nên tắt TLS ở production để chữa nhanh. Kiểm tra truststore, hostname verification, JAAS username/password, CA, broker logs. Mitigation: sửa truststore/secret, rotate credential. Xác minh: admin CLI list topic được.

## 15. Partition Reassignment Chậm Hoặc Kẹt

Dấu hiệu: reassignment verify chưa hoàn tất lâu. Ảnh hưởng: network/disk cao, ISR biến động. Không nên chạy nhiều reassignment lớn song song. Kiểm tra verify, broker logs, disk/network, ISR, throttle. Mitigation: throttle reassignment, giảm số partition mỗi batch. Xác minh: verify complete, ISR đủ.

## 16. Large Message Fail

Dấu hiệu: `RecordTooLarge`. Ảnh hưởng: producer fail, batch fail. Không nên tăng giới hạn toàn cluster trước khi hiểu payload. Kiểm tra topic/broker max bytes, payload source, producer config, logs. Mitigation: dùng object storage và gửi reference. Xác minh: payload nhỏ produce thành công.

## 17. KRaft Controller Quorum Không Ổn Định

Dấu hiệu: metadata operation timeout, controller đổi liên tục. Ảnh hưởng: create topic, leader election, metadata update chậm. Không nên restart cả 3 controller cùng lúc. Kiểm tra `kafka-metadata-quorum.sh`, broker logs, CPU/disk/network, container health. Mitigation: khôi phục node lỗi, giảm load. Lâu dài: tách controller ở production.

## 18. MirrorMaker Replication Lag Tăng

Dấu hiệu: secondary thiếu record, MM2 logs lag. Ảnh hưởng: RPO xấu. Không nên coi replication là backup. Kiểm tra MM2 logs, source/target topic, consumer group offset, network, target broker. Mitigation: scale/tune MM2, giảm source traffic, kiểm tra target capacity. Xác minh: consume từ secondary thấy event mới.
