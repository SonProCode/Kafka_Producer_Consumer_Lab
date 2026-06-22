# Troubleshooting

## Docker Compose Không Lên

Triệu chứng: container restart hoặc unhealthy. Kiểm tra:

```bash
docker compose config
docker compose ps
docker compose logs --tail=200 kafka-1
```

Nguyên nhân thường gặp: thiếu RAM, port bị chiếm, build `lab-cli` không tải được dependency, volume cũ chứa cluster id khác. Cách xử lý local: `make reset`, kiểm tra `.env`, chạy lại `make up`.

## Topic Không Tạo Được

Triệu chứng: `Replication factor: 3 larger than available brokers`. Nghĩa là chưa đủ 3 broker healthy. Chạy `./scripts/bootstrap/wait-for-kafka.sh`, `docker compose ps`, sau đó tạo lại topic.

## Producer Không Kết Nối Được Từ Host

Kiểm tra dùng bootstrap `localhost:19092,localhost:29092,localhost:39092`. Nếu chạy trong container, dùng `kafka-1:9092,kafka-2:9092,kafka-3:9092`. Sai advertised listener là nguyên nhân phổ biến.

## `NotEnoughReplicas`

Nghĩa là `acks=all` không đạt `min.insync.replicas`. Chạy:

```bash
docker compose exec lab-cli kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic orders.v1
```

Khôi phục broker và chờ ISR expand trước khi kết luận mất dữ liệu.

## Consumer Lag Không Giảm

Kiểm tra group:

```bash
docker compose exec lab-cli kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --describe --group slow-demo
```

Nếu consumer ít hơn partition, có thể scale thêm. Nếu consumer đã nhiều hơn partition, thêm consumer không tăng throughput. Nếu chỉ một partition lag, kiểm tra hot key.

## Rebalance Liên Tục

Nguyên nhân: consumer crash, xử lý quá lâu, `max.poll.interval.ms` thấp, heartbeat không ổn. Giảm batch, commit rõ ràng, tách xử lý lâu sang worker pool.

## `RecordTooLarge`

Lab cố tình tạo lỗi này bằng `oversized_producer.py`. Production nên gửi object lớn vào object storage và chỉ gửi reference qua Kafka.

## Compaction Không Xảy Ra Ngay

Log compaction chạy bất đồng bộ. Không dùng compacted topic để kiểm chứng “xóa ngay”. `order-state.v1` phù hợp latest state, `audit.v1` phù hợp audit immutable.

## Security Profile

Nếu TLS/SASL fail, chạy lại:

```bash
./scripts/security/generate-certs.sh
docker compose -f docker-compose.security.yml logs --tail=200 kafka-secure
```

Không commit file trong `configs/security/generated/`.
