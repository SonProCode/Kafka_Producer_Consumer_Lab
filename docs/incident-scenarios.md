# Incident Scenarios

Scenario chính:

1. Stop một broker và quan sát ISR shrink.
2. Stop leader của partition, quan sát Leader election (bầu leader mới).
3. Stop hai broker, dùng `acks=all` để thấy write fail vì `min.insync.replicas=2`.
4. Chạy slow consumer để tạo lag.
5. Gửi poison message và xác nhận DLT nhận record.
6. Gửi oversized message để thấy `RecordTooLarge`.
7. Bật MirrorMaker 2 và shutdown primary có kiểm soát để consume từ secondary.

Mỗi scenario phải có rollback: start broker lại, gỡ network delay, dừng slow consumer, hoặc reset môi trường bằng `make reset`.
