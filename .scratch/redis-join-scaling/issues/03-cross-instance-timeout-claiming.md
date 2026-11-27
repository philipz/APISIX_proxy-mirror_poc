# 03: Cross-Instance Timeout Claiming via Redis Sorted Set

**What to build:** 在 Redis 狀態儲存後端實作跨實例原子逾時偵測機制：每筆待配對請求寫入時同步於 Redis Sorted Set（`diff:deadlines`）登錄過期時間戳，各比對引擎實例背景定期呼叫 Lua Script (`claim_expired`) 原子搶佔到期項目並產出 `SHADOW_MISSING_OR_TIMEOUT`，確保多實例環境下每筆逾時或單邊缺失請求皆保留原始 URI 與 `traffic_type`，且嚴格僅告警一次。

**Blocked by:** 02: Redis Atomic Pairing and Cluster-Consistent Stats/Results

**Status:** ready-for-agent

- [ ] 當 `upsert_and_pair` 建立新待配對項目時，同步以 `first_seen + JOIN_TTL_SECONDS` 作為 score 寫入 `diff:deadlines`；當成功配對刪除時，同步將該 `request_id` 自 `diff:deadlines` 與 `diff:pending_type:*` 移除
- [ ] 實作 `claim_expired` Lua Script：依目前時間原子篩選到期項目（批次上限可控），透過原子搶佔確保僅有一個實例能領取該筆逾時資料，並同步清理待配對 Key 與 `pending_type` 集合
- [ ] 逾時產出的 `SHADOW_MISSING_OR_TIMEOUT` 結果完整保留原始 `uri`、`traffic_type`（`read` 或 `write`）與缺失原因（`candidate_missing_within_ttl` 或 `primary_missing_within_ttl`），並正確更新 Redis 全叢集統計與異常清單
- [ ] 多執行緒並發搶佔契約測試驗證：多個實例同時掃描同一批到期項目時，每筆 `X-Request-Id` 嚴格只被領取並記錄一次，且未到期項目不會被誤搶
