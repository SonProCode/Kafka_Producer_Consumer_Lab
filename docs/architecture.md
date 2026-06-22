# Architecture

Lab dùng e-commerce event-driven gồm `order-service`, `payment-service`, `inventory-service`, `fulfillment-service`, `notification-service`, `analytics-service`, `audit-service`.

Core cluster có 3 Kafka node chạy KRaft mode. Mỗi node vừa là broker vừa là controller để tiết kiệm tài nguyên local. Production thật nên cân nhắc tách controller quorum và broker, đặt broker theo rack/zone, bật TLS/SASL, monitoring JMX đầy đủ và thiết kế disk riêng.

Event envelope chuẩn:

```json
{
  "event_id": "uuid",
  "event_type": "OrderCreated",
  "event_version": 1,
  "occurred_at": "ISO-8601 timestamp",
  "trace_id": "uuid",
  "producer": "order-service",
  "key": "order_id",
  "payload": {}
}
```

Các event cùng đơn hàng dùng `order_id` làm Kafka key. Cùng key thường route vào cùng partition; Kafka chỉ đảm bảo ordering trong từng partition, không có ordering toàn topic.
