# Security Model

Profile security minh họa TLS, SASL/SCRAM và ACL cơ bản. Secret nằm trong `.env` hoặc `configs/security/generated/` và đã được `.gitignore`.

Principal:

| Principal | Quyền mong muốn |
| --- | --- |
| `admin` | Quản trị topic/ACL |
| `order-producer` | Produce `orders.v1` |
| `fulfillment-consumer` | Consume `orders.v1`, produce `fulfillment.v1` |
| `analytics-consumer` | Consume bằng group analytics riêng |
| `readonly-auditor` | Read `audit.v1`, không produce |
| `unauthorized-user` | Bị deny |

Production thật cần secret manager, certificate rotation, ACL least privilege, audit log, tách admin user khỏi application user. SASL/PLAIN không có TLS là không an toàn.
