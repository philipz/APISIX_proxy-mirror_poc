# 02: Redis Atomic Pairing and Cluster-Consistent Stats/Results

**What to build:** 實作支援單節點與 Cluster/Sentinel 連線組態的 Redis 狀態儲存後端，透過單一 Redis Lua Script (`upsert_and_pair`) 原子完成跨實例 **Primary** 與 **Candidate** 訊息的 `X-Request-Id` 配對，並將 Read/Write 統計計數、四類 **Diff Verdict** 計數、最新結果與異常清單集中存於 Redis，同時讓各實例按實例識別碼分檔輸出本地 JSONL 報告，避免多程序寫入交錯。

**Blocked by:** 01: Prefactor Diff Engine State Store Abstraction

**Status:** ready-for-agent

- [ ] 實作 Redis 狀態儲存後端，支援透過環境變數切換單節點與 Cluster/Sentinel 連線組態，並以統一 Key Schema 儲存待配對資料（`diff:pending:{request_id}`）、分類待配對集合（`diff:pending_type:{read|write}`）、統計雜湊（`diff:stats`）與有界清單（`diff:results`、`diff:mismatches`）
- [ ] 實作 `upsert_and_pair` Lua Script：當對側角色尚未抵達時原子寫入自身 payload、設定過期時間並回傳等待狀態；當對側角色已存在時原子讀取對側 payload、刪除待配對 Key 並回傳完整配對
- [ ] 多執行緒並發契約測試驗證：當同一 `X-Request-Id` 的 **Primary** 與 **Candidate** 幾乎同時抵達不同客戶端時，恰好只有一方取得配對結果並產出唯一一筆 **Diff Verdict**（0 重複、0 遺漏）
- [ ] 呼叫任一連接同一 Redis 的比對引擎實例執行 `GET /stats`、`GET /results`、`GET /report` 皆回傳全叢集一致的 Read/Write 統計與明細；呼叫 `POST /reset` 能清空全叢集在 Redis 中的待配對狀態、計數與結果清單
- [ ] 各實例本地 JSONL 報告依唯一實例識別碼分檔寫入，避免多實例同時寫入同一檔案造成內容交錯
