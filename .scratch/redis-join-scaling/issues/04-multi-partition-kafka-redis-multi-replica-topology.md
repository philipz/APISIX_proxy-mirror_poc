# 04: Multi-Partition Kafka, Redis, and Multi-Replica Diff Engine Topology

**What to build:** 在 `feat/high-qps-arch` 分支擴充容器編排拓樸，納入單節點 Redis 服務（含健康檢查）、將 4 條進入比對引擎的主題調整為可設定的多 Partition（預設 4，同時維持 `shadow-diff-write-requests` 為 1 Partition 以確保寫入保序），並啟動至少 2 個共用同一 Kafka Consumer Group 與 Redis 的比對引擎實例，讓高 QPS 水平擴展環境可一鍵啟動並正常提供查詢入口。

**Blocked by:** 03: Cross-Instance Timeout Claiming via Redis Sorted Set

**Status:** ready-for-agent

- [ ] 容器編排新增單節點 `redis:7-alpine` 服務並具備健康檢查，比對引擎於 Redis 與 Kafka 初始化皆就緒後啟動
- [ ] Kafka 主題初始化將 `shadow-diff-primary`、`shadow-diff-candidate`、`shadow-diff-write-primary` 與 `shadow-diff-write-candidate` 建立為多 Partition（預設 4，可透過環境變數調整），且 `shadow-diff-write-requests` 嚴格維持 `PartitionCount: 1`
- [ ] 維持 ADR-0001（Kafka 鎖定 `apache/kafka:3.9.2`）與 ADR-0002（APISIX 內部迴圈採集路由零侵入設計），`write-replay-worker` 維持單實例保序重播
- [ ] 同時啟動至少 2 個比對引擎實例，共用相同 Kafka `group.id` 與 Redis 連線，且各自具備獨立實例識別碼與對外可存取的查詢端點
- [ ] 單一啟動指令可順利拉起全部容器並通過健康檢查，Kafka Consumer Group 顯示多個比對引擎實例皆成功分配到 Partition
