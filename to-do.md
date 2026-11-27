# Write 一致性驗證與平滑切流規格書

## Problem Statement

在目前的 Shadow Diff 架構中，APISIX 透過 `proxy-mirror` 與 `/_shadow/*` 內部迴圈採集路由，僅對唯讀查詢（`GET`）進行 **Primary** 與 **Candidate** 的雙端回應比對。為了避免重複寫入、Unique Key 衝突、重複扣款與外部副作用，`POST` / `PUT` / `DELETE` 等寫入（Write）路由刻意不掛載 `proxy-mirror`。

這導致在遷移驗證階段出現以下缺口：
1. 團隊無法於切流前驗證 **Primary** 與 **Candidate** 在寫入請求上的業務邏輯、資料檢核與狀態機轉移是否一致。
2. 許多寫入端點只回傳簡短的成功回應（如 `200 OK`），僅比對 HTTP Response 無法察覺資料庫持久化欄位、數值精度或外部副作用的差異。
3. 在 **Primary** 與 **Candidate** 各自擁有獨立資料庫的情況下，若缺乏切寫護欄與反向資料同步，一旦在最後階段切換寫入流量後發生異常，將無法秒級無損回滾。

---

## Solution

採用 **「非同步錄製 + 隔離保序重播 + 三維度 Diff + 灰階切寫護欄」** 的機制，在不影響線上 **Primary** 寫入安全的前提下，完成 **Candidate** 寫入邏輯與結果的完整驗證並支援平滑切流：

1. **閘道零雙寫錄製**：Write 安全路由維持不掛載 `proxy-mirror`，改為掛載 `kafka-logger` 非同步錄製請求內容與 **Primary** 回應，並以 `X-Request-Id` 貫穿全鏈路。
2. **Baseline 快照與隔離保序重播**：驗證啟動前先以 **Primary** 資料庫基準快照還原出 **Candidate** 的隔離 Shadow DB；由 Write Replay Worker 依序消費 Kafka 錄製請求（POC 階段單一 Partition 全域 FIFO；生產環境依業務主鍵分區），執行 ID Mapping 替換與外部依賴 Mock 後，重播至隔離環境的 **Candidate**。
3. **三維度一致性比對**：Replay Worker 於 **Candidate** 寫入完成後，主動查詢 **Primary** DB 與 **Candidate** Shadow DB 該筆資料列，連同 HTTP 回應與預期外部副作用 Payload 送交比對引擎產出 **Diff Verdict**。
4. **灰階切寫與秒級回滾**：切流前透過 CDC 追平生產資料庫並開啟 **Candidate DB → Primary DB** 反向同步護欄，再透過 `traffic-split` 灰階切換寫入流量，確保異常時可秒級切回 **Primary** 且零資料遺失。

---

## User Stories

1. As a migration engineer, I want the APISIX write route to record write requests and **Primary** responses to Kafka without enabling `proxy-mirror`, so that production data is never double-written or corrupted.
2. As a migration engineer, I want to initialize the **Candidate** Shadow DB from a **Primary** baseline snapshot before recording starts, so that subsequent `PUT` and `DELETE` replays execute against identical initial state.
3. As a migration engineer, I want recorded write requests for the same business entity to be consumed strictly in order (FIFO), so that `POST -> PUT -> DELETE` state transitions do not fail due to out-of-order replay.
4. As a migration engineer, I want the Write Replay Worker to maintain a `primary_id` to `candidate_id` mapping table for auto-incremented primary keys, so that follow-up `PUT` and `DELETE` requests target the correct record in the **Candidate** Shadow DB.
5. As a platform operator, I want external side effects (payments, notifications, outbound MQ events) in the **Candidate** shadow environment to route to Mock/No-Op adapters and emit their intended payloads, so that replaying production traffic never triggers real external actions while still allowing payload verification.
6. As a QA engineer, I want the Write Replay Worker to query both **Primary** DB and **Candidate** Shadow DB records immediately after each replayed write, so that persisted database state differences are captured even when HTTP responses look identical.
7. As a QA engineer, I want the diff engine to compare HTTP responses, persisted DB records, and mocked side-effect payloads under the same `X-Request-Id`, so that I receive a unified **Diff Verdict** (`EXACT_MATCH`, `NOISE_ONLY_DIFF`, `BUSINESS_MISMATCH`, or `SHADOW_MISSING_OR_TIMEOUT`).
8. As a release manager, I want to gate the Stage 4 write cutover on zero `BUSINESS_MISMATCH` across both read shadow traffic and write replay verification, so that cutover readiness is objectively measurable.
9. As an SRE, I want reverse CDC synchronization from **Candidate** DB back to **Primary** DB during canary write cutover (`traffic-split`), so that we can roll back write traffic to **Primary** within seconds without losing newly written data.

---

## Implementation Decisions

- **維持 Write 路由無鏡像設計**：APISIX 的 Write 路由（`POST` / `PUT` / `DELETE`）嚴禁掛載 `proxy-mirror`，僅掛載 `request-id` 與 `kafka-logger`，將請求與 **Primary** 回應寫入獨立的寫入錄製主題（`shadow-diff-write-requests`）。
- **獨立資料庫拓樸**：**Primary** 與 **Candidate** 使用各自獨立的資料庫；影子驗證期間 **Candidate** 連接獨立的 Shadow DB，切流階段 **Candidate** 連接追平後的生產資料庫。
- **Baseline 快照切入點**：開啟寫入錄製前必須完成 **Primary** DB 至 Shadow DB 的基準快照匯入並鎖定基準時間點；驗證期間禁止任何繞過 APISIX 閘道的背景排程直接異動 **Primary** DB。
- **分區保序模型**：POC 階段將寫入錄製主題設為單一 Partition 以保證全域嚴格 FIFO；生產架構規範於閘道層萃取業務主鍵（例如訂單 ID）作為 Kafka Partition Key，確保單一實體操作順序不亂。
- **Write Replay Worker 模組**：新增獨立的背景重播服務，負責：
  - 依序消費錄製主題並以 `X-Request-Id` 串接上下文。
  - 維護 `primary_id ↔ candidate_id` 映射表，於重播 `PUT` / `DELETE` 時自動改寫路徑與請求主體中的主鍵（若業務已改採請求端 UUID／冪等鍵則可略過映射）。
  - 將重播請求送往隔離的 **Candidate**，並攔截／擷取 Mock Adapter 產出的預期外部副作用 Payload。
  - 寫入完成後主動查詢 **Primary** DB 與 Shadow DB 對應資料列，分別將雙端完整快照（HTTP + DB Record + Side-Effect Payload）發送至 `shadow-diff-write-primary` 與 `shadow-diff-write-candidate` 主題。
- **比對引擎三維度擴充**：比對引擎沿用 `X-Request-Id` 滑動視窗合流機制，擴充支援 Write 事件的三維度正規化比對（HTTP Diff、DB State Diff、Side-Effect Diff），並於 Normalizer 排除時間戳（如 `created_at`、`updated_at`）與映射後主鍵差異，於統計輸出區分 Read 與 Write 指標。
- **Stage 4 灰階切寫與反向護欄**：
  - 寫入切流前透過 CDC 將生產 **Candidate** DB 與 **Primary** DB 追平，並預先開啟 **Candidate DB → Primary DB** 的反向 CDC 同步。
  - 透過 APISIX `traffic-split` 外掛以條件或比例灰階放量（`5% → 25% → 50% → 100%`）；觀察期內隨時可透過調降權重秒級無損回滾至 **Primary**。

---

## Testing Decisions

- **測試原則**：僅針對系統外部可觀察行為進行端到端與整合測試（不測試 Worker 或比對引擎內部私有函式實作），包含：APISIX 請求轉發與日誌錄製結果、**Candidate** 重播後的 HTTP 回應與 Shadow DB 持久化狀態、Mock 端點收到的外部請求、以及最終產出的 **Diff Verdict** 報告。
- **測試接縫（Seams）**：
  - **閘道錄製接縫**：透過對 APISIX 發送真實 `POST` / `PUT` / `DELETE` 請求，驗證 **Primary** 僅被寫入一次、**Candidate** 不會收到即時 HTTP 請求，且 Kafka 錄製主題完整出現含 `X-Request-Id` 的事件。
  - **重播與三維度比對接縫**：以預設的 Baseline DB 快照為起點，透過發送一連串 `POST（建單）→ PUT（修改）→ DELETE（取消）` 請求並讀取比對引擎的結果報表與 `/stats` 端點，驗證整體閉環（涵蓋 `EXACT_MATCH`、ID 映射正確性、外部依賴未打向真實端點、以及刻意注入邏輯差異時能精準回報 `BUSINESS_MISMATCH`）。
  - **切寫與回滾接縫**：透過調整 APISIX `traffic-split` 權重驗證灰階導流與權重歸零後的即時回滾行為。
- **既有先例（Prior Art）**：沿用既有唯讀 Shadow Diff 的端到端驗證方式（從 APISIX 入口發起 HTTP 請求，最終檢查比對引擎產出的報告檔案與統計 API）。

---

## Out of Scope

- **不支援線上即時 `proxy-mirror` 雙寫**：閘道層不直接對線上 Write 流量開啟即時鏡像。
- **不處理繞過 APISIX 的資料庫異動**：驗證期間直接連進 **Primary** DB 執行的批次排程或人工 SQL 不在本設計的自動錄製與重播範圍內。
- **不於 POC 階段建置多表跨庫 CDC 變更事件比對（Debezium）**：POC 階段 DB 狀態比對採 Replay Worker 主動查詢對照實作；CDC 僅用於生產環境 Stage 4 切流時的資料追平與反向同步護欄。
- **不直接修改現有組態與程式碼**：本規格書僅定義設計與待辦項目，實際程式與組態變更待後續依待辦清單排程實作。

---

## Further Notes

### 實作待辦清單（To-Do Checklist）

- [x] **基礎設施與 Kafka**：補齊 **Primary** DB 與 Shadow DB 測試執行環境；建立 `shadow-diff-write-requests`（`partitions = 1`）、`shadow-diff-write-primary`、`shadow-diff-write-candidate` 主題；設定外部依賴 Mock／WireMock 服務（[docker-compose.yml](docker-compose.yml)、[mock-side-effects/app.py](mock-side-effects/app.py)）。
- [x] **APISIX 路由調整**：確認 `order-write-primary-only` 不掛載 `proxy-mirror`，補掛 `kafka-logger` 錄製請求與 **Primary** 回應（[conf/apisix.yaml](conf/apisix.yaml)）；準備 Stage 4 `traffic-split` 灰階切流組態範本與操作工具（[conf/apisix-stage4-canary.yaml](conf/apisix-stage4-canary.yaml)、[scripts/canary_traffic_split.py](scripts/canary_traffic_split.py)）。
- [x] **Write Replay Worker**：實作保序 Kafka 消費、`primary_id ↔ candidate_id` 映射與改寫、隔離 **Candidate** 重播、Mock Side-Effect Payload 擷取，以及重播後主動查詢雙端 DB Record 送交比對主題（[write-replay-worker/worker.py](write-replay-worker/worker.py)）。
- [x] **比對引擎擴充**：支援 Write 事件的三維度 Diff（HTTP + DB State + Side-Effect）、時間戳與主鍵雜訊正規化，以及讀／寫分開統計（[diff-engine/app.py](diff-engine/app.py)）。
- [x] **驗證劇本**：撰寫 Baseline 快照重置腳本與 `POST → PUT → DELETE` 端到端回歸測試（[scripts/init_shadow_db.py](scripts/init_shadow_db.py)、[scripts/verify_write_e2e_regression.py](scripts/verify_write_e2e_regression.py)、[scripts/verify_canary_cutover_rollback.py](scripts/verify_canary_cutover_rollback.py)、`tests/test_ticket_01..06_*.py`），確認零 `BUSINESS_MISMATCH` 後整合更新至專案架構文件（[arch.md](arch.md)、[README.md](README.md)）。
