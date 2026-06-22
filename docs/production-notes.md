# Production Notes

Lab này phân biệt rõ ba lớp:

1. Local learning: 3 node vừa broker vừa controller, heap nhỏ, Docker volume local.
2. Production-inspired simplified: RF=3, `min.insync.replicas=2`, tắt auto topic creation, tắt unclean leader election.
3. Production thật: tách controller/broker, multi-AZ/rack awareness, TLS/SASL/ACL bắt buộc, quota, Cruise Control hoặc tooling cân bằng partition, backup/DR độc lập, observability JMX/OpenTelemetry, incident runbook đã diễn tập.

Không coi replication là backup. Replication bảo vệ availability/durability trong một số failure mode, nhưng không thay thế point-in-time backup, legal hold hoặc khôi phục do delete nhầm.
