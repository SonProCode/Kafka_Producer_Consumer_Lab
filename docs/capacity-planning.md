# Capacity Planning

Capacity planning cần bắt đầu từ throughput vào/ra, retention, payload size, replication factor và consumer concurrency.

Công thức gần đúng:

```text
disk_required = ingest_bytes_per_day * retention_days * replication_factor * safety_factor
consumer_parallelism_max = partition_count_per_topic
```

Ví dụ local: 10 GB/ngày, retention 3 ngày, RF=3, safety 1.3 cần khoảng 117 GB raw disk. Đây chỉ là ước lượng; production phải tính compression, compaction, segment, index file, headroom cho reassignment và broker recovery.

Quy tắc thực hành: đặt `min.insync.replicas=2` với RF=3 cho topic quan trọng; theo dõi Consumer lag (độ trễ tiêu thụ), ISR, disk usage và request latency; không tăng partition nếu vấn đề thực sự là hot key hoặc consumer side effect chậm.
