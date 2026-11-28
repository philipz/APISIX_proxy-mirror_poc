# 高 QPS 水平擴展實作規格：Kafka 多分區 + 多實例 Diff Engine + 共用 Redis 合流視窗（解法 1）

> 目標開發分支：`feat/high-qps-arch`（嚴禁直接於 `main` 分支修改或合入）  
> 適用領域術語：**Primary**、**Candidate**、**Shadow Request**、**Diff Verdict**

---

## Problem Statement

隨著系統流量提升至中大型 QPS 量級（數千至上萬 QPS），現行單節點 Kafka 單分區（1 Partition）與單實例比對引擎（Diff Engine）已無法負荷所有 Read 與 Write 的雙端比對流向：

1. **Kafka 單分區吞吐瓶頸**：現行 Read（`shadow-diff-primary`、`shadow-diff-candidate`）與 Write 比對主題（`shadow-diff-write-primary`、`shadow-diff-write-candidate`）皆僅有 1 個 Partition，無法透過增加 Consumer 實例來分攤消費與比對負載。
2. **單機記憶體合流導致無法水平擴展**：現行比對引擎將等待配對的 `X-Request-Id` 暫存於單一程序的記憶體中。一旦將比對主題切為多 Partition 並啟動多個比對引擎實例，由於 APISIX `kafka-logger` 未將 `X-Request-Id` 作為 Kafka Message Key，同一筆請求的 **Primary** 與 **Candidate** 訊息會落入不同 Partition 並被分配至不同實例，造成跨實例互等逾時與大量誤報 `SHADOW_MISSING_OR_TIMEOUT`。
3. **多實例下的統計與報告分裂**：單機記憶體統計與單一本地報告檔在多實例部署下會導致各實例回傳的 `/stats`、`/results`、`/report` 不一致，甚至發生多程序並發寫入同一檔案造成的內容交錯。

---

## Solution

採用 **解法 1（Kafka 多分區 + 多實例無狀態 Diff Engine + 共用 Redis 共享合流視窗）** 解除比對層吞吐瓶頸，同時保留既有 Read 鏡像與 Write 保序重播的語意完整性：

1. **比對主題多分區化**：將進入比對引擎的 4 條主題（`shadow-diff-primary`、`shadow-diff-candidate`、`shadow-diff-write-primary`、`shadow-diff-write-candidate`）擴展為多 Partition（開發驗證預設 4 Partitions，正式環境可依叢集規模調整），而寫入錄製主題 `shadow-diff-write-requests` 維持 1 Partition 以確保 `POST → PUT → DELETE` 全域 FIFO 保序與既有 ID Mapping 正確性。
2. **Redis 原子共享合流視窗**：將比對引擎的合流暫存與逾時追蹤外移至共用 Redis，透過單一 **Redis Lua Script** 原子執行「檢查對側 → 取出配對並刪除」或「寫入暫存並設定 TTL 與到期時間戳」，確保多實例下每筆 `X-Request-Id` 嚴格 Exactly-Once 配對。
3. **跨實例原子逾時搶佔**：維護 Redis Sorted Set 記錄每筆待配對請求的到期時間戳，由各比對引擎實例背景以 Lua 腳本原子搶佔已逾時項目，保留原始 URI 與 `traffic_type` 資訊，並確保每筆逾時請求僅產出一次 `SHADOW_MISSING_OR_TIMEOUT`。
4. **叢集一致的統計與查詢視圖**：將 Read 與 Write 的計數器、各類 **Diff Verdict** 統計、最新比對結果與異常明細集中儲存於 Redis，使呼叫任一比對引擎實例的 `/stats`、`/results`、`/report` 與 `/reset` 皆維持 100% 向下相容且全叢集一致。

---

## User Stories

1. 身為平台架構師，我想要在 `feat/high-qps-arch` 分支上建立高 QPS 擴展規格與實作，以便在不影響 `main` 分支穩定性的前提下進行高吞吐架構演進。
2. 身為系統維運工程師，我想要將 `shadow-diff-primary`、`shadow-diff-candidate`、`shadow-diff-write-primary` 與 `shadow-diff-write-candidate` 擴展為多 Partition，以便 Kafka 能將消費負載分散給多個比對引擎實例。
3. 身為系統維運工程師，我想要同時啟動多個共用同一個 Kafka Consumer Group 的比對引擎實例，以便隨流量成長線性增加比對算力。
4. 身為系統維運工程師，我想要在 APISIX `kafka-logger` 維持既有設定（不需強制改寫 Message Key）的情況下，仍能讓不同實例收到的 **Primary** 與 **Candidate** 訊息正確配對，以便零侵入升級高吞吐架構。
5. 身為遷移驗證工程師，我想要當同一筆 `X-Request-Id` 的 **Primary** 與 **Candidate** 訊息幾乎同時抵達不同比對引擎實例時，系統能原子地完成配對且只產出一筆 **Diff Verdict**，以便避免重複計算或遺漏比對。
6. 身為遷移驗證工程師，我想要當 **Candidate** 發生逾時或未回傳時，多實例比對引擎仍能精準產出且僅產出一筆 `SHADOW_MISSING_OR_TIMEOUT`（附帶原始 URI 與 `traffic_type`），以便告警統計準確無誤。
7. 身為遷移驗證工程師，我想要 Read 請求（JSON 與 JSP HTML）在多實例擴展後，其 `X-Request-Id` 配對率仍維持 99.5% 以上，以便符合既有驗收門檻。
8. 身為遷移驗證工程師，我想要 Write 請求的三維度比對（HTTP + DB State + Side-Effect）在多實例擴展後仍完全正常運作，且 `shadow-diff-write-requests` 維持單分區保序，以便不破壞 `POST → PUT → DELETE` 狀態鏈與 ID Mapping。
9. 身為遷移驗證工程師，我想要查詢任一比對引擎實例的 `GET /stats` 時，都能取得整個叢集的 Read 與 Write 彙總統計（包含 `by_traffic_type` 與 `pending_count`），以便監控儀表板與自動化腳本不需逐一聚合各實例數據。
10. 身為遷移驗證工程師，我想要查詢任一比對引擎實例的 `GET /results`（含 `traffic_type` 與 `verdict` 篩選）與 `GET /report` 時，能看到全叢集最新的比對明細與異常清單，以便快速排查 `BUSINESS_MISMATCH`。
11. 身為自動化測試工程師，我想要呼叫任一比對引擎實例的 `POST /reset` 時，能清空全叢集在 Redis 中的待配對狀態、統計計數與結果清單，以便各個測試劇本彼此獨立且可重複執行。
12. 身為系統維運工程師，我想要各比對引擎實例的本地 JSONL 報告檔以實例識別碼區隔寫入，以便避免多容器同時寫入同一檔案造成的內容損毀。
13. 身為平台架構師，我想要比對引擎的 Redis 連線層抽象支援單節點與正式環境的 Redis Cluster / Sentinel 連線組態，以便開發驗證使用輕量單節點、上線時無須重寫程式碼即可平滑切換至高可用叢集。
14. 身為系統維運工程師，我想要在開發驗證環境中透過單一 Docker Compose 指令啟動 Kafka 多分區、Redis 與多個比對引擎實例，以便快速重現與驗證跨實例合流行為。
15. 身為遷移驗證工程師，我想要在既有 38 項單元測試與 Read/Write 端到端回歸測試腳本無須修改外部呼叫介面的情況下全數通過，以便確保升級完全向下相容。

---

## Implementation Decisions

### 1. 架構邊界與既有 ADR 遵循
- **Kafka 版本相容性**：持續遵守既有 ADR-0001，Broker 鎖定 `apache/kafka:3.9.2`（KRaft 模式），APISIX `kafka-logger` 維持 `api_version: 2`。
- **零侵入鏡像採集**：持續遵守既有 ADR-0002，Read 流量維持 APISIX `proxy-mirror` + `/_shadow/*` 內部迴圈採集，不改動 **Candidate** 業務程式碼。
- **分區擴展邊界**：
  - `shadow-diff-primary`、`shadow-diff-candidate`、`shadow-diff-write-primary`、`shadow-diff-write-candidate` 擴展為多 Partition（開發驗證預設 `4`，透過環境變數可調）。
  - `shadow-diff-write-requests` **嚴格維持 `1 Partition`**，`write-replay-worker` 維持單實例保序重播。

### 2. 狀態儲存層抽象（State Store Abstraction）
- 將比對引擎原本內嵌於模組全域變數的待配對暫存、統計計數與結果儲存，抽離為統一的狀態儲存介面，提供兩種後端實作：
  - **Redis 後端（高 QPS 預設）**：供多實例共享狀態。
  - **記憶體後端（可選回退）**：供無 Redis 的純本地單元測試或單機除錯使用。
- Redis 連線組態透過環境變數注入（支援單節點 URI 與 Cluster/Sentinel 模式切換），所有 Lua 腳本與 Key 設計須符合 Redis Cluster 的 Hash Tag 規範（例如於同一筆請求的相關操作確保槽位一致或拆分為獨立單 Key 操作）。

### 3. Redis Key Schema 與原子狀態機（決策契約）

```text
Key 設計：
- diff:pending:{request_id}    (Hash, TTL = JOIN_TTL_SECONDS + 緩衝秒數)
    fields: primary, candidate, traffic_type, first_seen
- diff:deadlines               (Sorted Set)
    member: {request_id}, score: first_seen + JOIN_TTL_SECONDS
- diff:pending_type:{type}     (Set, type ∈ {read, write})
    member: {request_id}  -- 用於 O(1) 精確查詢各 traffic_type 的 pending_count
- diff:stats                   (Hash)
    fields: total_primary, total_candidate, total_write_primary, total_write_candidate,
            verdict:read:{VERDICT}, verdict:write:{VERDICT}
- diff:results                 (List, LTRIM 保留最新 N 筆，預設 2000)
- diff:mismatches              (List, LTRIM 保留最新 N 筆異常，供 /report 快速查詢)
```

- **合流單鍵 Lua Script（`UPSERT_AND_PAIR_LUA`）與補償清理**（詳見 [ADR-0003](../adr/0003-single-key-lua-redis-join-window.md)）：
  - 輸入：`KEYS[1] = diff:pending:{request_id}`，搭配 `role`（`primary` / `candidate`）、`opposite_role`、`traffic_type`（`read` / `write`）、序列化後的 `payload`、`now`、`expire_seconds`（`ttl + 緩衝秒數`）。
  - 原子行為與叢集槽位安全流程：
    1. 在單一 Key `diff:pending:{request_id}` 上原子檢查是否已存在對側角色欄位。
    2. **若對側已存在**：讀取對側 payload 並立即刪除 `diff:pending:{request_id}`，回傳對側 payload；呼叫端隨即從 `diff:deadlines` 與 `diff:pending_type:*` 移除該 `request_id`，並由當前實例執行比對。
    3. **若對側尚未存在**：寫入自身角色欄位、`traffic_type` 與 `first_seen`，設定 Key 過期時間並回傳 `nil`；呼叫端隨即將 `request_id` 登錄至 `diff:pending_type:{traffic_type}` 與 `diff:deadlines`（`NX`，score = `now + ttl`），再以 `HEXISTS` 確認該待配對欄位仍存在，若在空窗期間已被對側配對刪除則立即補償清理 `diff:deadlines` 與 `diff:pending_type:*`。
- **逾時搶佔單鍵 Lua Script（`CLAIM_EXPIRED_LUA` + `POP_PENDING_LUA`）**：
  - 各實例於背景輪詢週期（受 `TIMEOUT_SWEEP_INTERVAL_SECONDS` 節流）先在單一 Key `diff:deadlines` 執行 `CLAIM_EXPIRED_LUA`：以 `ZRANGEBYSCORE diff:deadlines -inf {now} LIMIT 0 {batch}` 找出到期 `request_id` 並逐筆以 `ZREM` 原子搶佔。
  - 對搶佔成功的 `request_id`，再於單一 Key `diff:pending:{request_id}` 執行 `POP_PENDING_LUA` 原子讀取並刪除待配對內容，同時清理 `diff:pending_type:*`；若待配對 Key 已被對側配對刪除則略過，否則由搶佔成功的單一實例產出 `SHADOW_MISSING_OR_TIMEOUT`。

### 4. API 契約與報告輸出相容性
- `GET /stats`、`GET /results`（含 `limit`、`traffic_type`、`verdict` 查詢參數）、`GET /report`（含 `limit`）與 `POST /reset` 維持既有回應欄位結構完全不變。
- 每個比對引擎實例透過環境變數取得唯一實例識別碼（預設容器主機名稱），將本地 JSONL 明細寫入按實例區隔的檔案路徑，避免多實例同時 append 單一檔案造成內容交錯；同時將結果寫入 `diff:results`（與異常時寫入 `diff:mismatches`）以提供全叢集一致的 API 查詢。

### 5. 容器編排與多實例部署配置
- 在開發與驗證編排中新增單節點 `redis:7-alpine` 服務（含健康檢查）。
- 支援啟動至少 2 個比對引擎實例（共享相同 Kafka `group.id` 與 Redis 連線），並透過環境變數控制比對主題的分區數（預設 4），同時保留單一入口埠或反向代理供外部查詢統計。

---

## Testing Decisions

### 什麼是好的測試
- 測試僅驗證**外部可觀測行為**（HTTP API 回應、**Diff Verdict** 統計、無重複判決、逾時準確性與跨實例一致性），不綁定內部函式私有狀態或實作細節。
- 針對高併發與跨實例情境，測試必須證明「當 **Primary** 與 **Candidate** 確定由不同比對引擎實例消費時，合流與統計仍完全正確」。

### 測試接縫（Testing Seam）與測試範圍
1. **最高層級端對端整合測試接縫（單一核心 Seam）**：
   - 入口：透過 APISIX `9080` 發送業務請求（涵蓋 Read JSON、Read JSP HTML 與 Write `POST → PUT → DELETE` 請求鏈）。
   - 後端拓樸：4 條比對主題設為 `4 Partitions`、`shadow-diff-write-requests` 維持 `1 Partition`、啟動至少 2 個比對引擎實例共用 Redis。
   - 驗證項目：
     - 批量發送 Read 請求（例如 200+ 筆）與 Write 請求鏈，從任一實例查詢 `/stats` 與 `/report`，驗證兩實例回傳完全一致的數據、Read 與 Write 配對率皆 >= 99.5%、且總判決數嚴格等於請求數（0 重複判決）。
     - 注入 **Candidate** 5 秒慢回應或強制單邊缺失，驗證多實例下僅產出 1 筆 `SHADOW_MISSING_OR_TIMEOUT` 且包含正確 URI 與 `traffic_type`。
     - 呼叫任一實例 `POST /reset`，驗證所有實例查詢 `/stats` 皆歸零。
2. **既有全量回歸測試（Prior Art）**：
   - 沿用專案既有的 Read 劇本驗證腳本、Write 端到端回歸腳本、Stage 4 灰階切流腳本，以及既有涵蓋 Ticket 01–06 的 38 項單元測試，確保在多實例 + Redis 架構下無回歸破壞。
3. **Redis 狀態機契約測試（模組邊界測試）**：
   - 針對 Redis 狀態儲存模組撰寫並發與邊界測試：模擬兩個執行緒/客戶端同時送入同一 `X-Request-Id` 的 `primary` 與 `candidate`，驗證恰好只有一方取得配對結果；模擬多實例同時呼叫逾時搶佔，驗證每筆逾時項目只被領取一次。

---

## Out of Scope

1. **Write 錄製主題與重播 Worker 的多實例化**：`shadow-diff-write-requests` 維持 `1 Partition`，`write-replay-worker` 維持單實例與 SQLite `id_mapping.db`；若未來 Write QPS 也需要水平擴展（例如依業務 Entity Key 分區 + 分散式 ID Mapping），另立獨立規格處理。
2. **本地開發環境部署 6 節點 Redis Cluster 或多節點 Kafka 叢集**：本次驗證環境使用單節點 Redis + 單 Broker 多 Partition Kafka 驗證跨實例合流邏輯；正式環境的多節點 Kafka KRaft 與 Redis Cluster 維運編排（如 Kubernetes / Helm）不在本次實作範圍內。
3. **解法 2（Apache Flink / Kafka Streams 串流 Join）**：屬於數萬 QPS 以上且強制 100% 全量比對的進階演進路線，不在本次規格範圍內。
4. **APISIX `kafka-logger` 自訂 Partition Key 或升級 Kafka 4.x**：不修改 APISIX 內建外掛原始碼，也不進行 Kafka 4.x 遷移。

---

## Further Notes

- **分支紀律**：所有本規格相關的設計文件、程式碼、容器編排與測試變更皆必須提交於 `feat/high-qps-arch` 分支，禁止直接變更 `main` 分支。
- **正式環境流量搭配建議**：在中大型正式系統落地本方案時，建議搭配 APISIX `proxy-mirror.sample_ratio`（例如先由 `0.05` 或 `0.1` 起步）控制 Redis 記憶體與網路頻寬壓力，再依實測記憶體與 P99 延遲數據逐步調升取樣比例或擴充 Redis Cluster 分片數。
- **Redis Cluster 相容提醒**：若正式環境切換至 Redis Cluster，請確認 `diff:pending:{request_id}` 單鍵操作與 `diff:deadlines` 全域 Sorted Set 在 Cluster 模式下不會混於同一個跨槽位（cross-slot）Lua 腳本中，必要時可將 `diff:deadlines` 按固定分片或以獨立指令處理，以符合 Redis Cluster 多鍵槽位限制。
