# Topic Design

| Topic | Partitions | RF | Cleanup | Mục đích |
| --- | ---: | ---: | --- | --- |
| `orders.v1` | 6 | 3 | delete | Sự kiện đơn hàng |
| `payments.v1` | 6 | 3 | delete | Thanh toán |
| `inventory.v1` | 6 | 3 | delete | Tồn kho |
| `fulfillment.v1` | 6 | 3 | delete | Fulfillment |
| `notifications.v1` | 3 | 3 | delete | Notification |
| `dead-letter.orders.v1` | 3 | 3 | delete | Dead Letter Topic |
| `order-state.v1` | 3 | 3 | compact | Latest order state |
| `audit.v1` | 3 | 3 | delete | Audit immutable |
| `retention-demo.v1` | 3 | 3 | delete | Retention ngắn |
| `large-message-demo.v1` | 1 | 3 | delete | Demo oversized |

Không nên dùng partition count quá lớn chỉ để “cho nhanh”. Partition count ảnh hưởng consumer parallelism, ordering theo key, metadata overhead, recovery time và reassignment cost. Hot key có thể làm một partition quá tải dù tổng partition lớn.
