# Apache APISIX Shadow Diff 系統架構與切換設計

本文件說明 `apisix_poc` 的整體拓樸、APISIX `proxy-mirror` 內部迴圈採集機制，以及如何確保 **Primary**（`mock-legacy-jsp`）與 **Candidate**（`mock-springboot`）完成雙端比對並平滑切換新舊系統（術語定義見 [GLOSSARY.md](GLOSSARY.md)）。

---

## 1. 整體架構圖

### 1.1 系統拓樸與資料流（Topology）

```mermaid
flowchart LR
    Client["用戶端 / 壓測工具"] -->|"HTTP GET / POST / PUT / DELETE"| APISIX

    subgraph APISIX["Apache APISIX Standalone (9080)"]
        direction TB
        R1["路由 1 & 4: Primary 唯讀查詢<br/>request-id → proxy-rewrite → proxy-mirror → kafka-logger"]
        R2["路由 2: Write 安全路由 (POST/PUT/DELETE)<br/>request-id → proxy-rewrite → kafka-logger<br/>(嚴禁掛載 proxy-mirror)"]
        R3["路由 3 & 5: /_shadow/* 內部迴圈採集<br/>ip-restriction (127.0.0.1) → proxy-rewrite → kafka-logger"]
        R1 -.->|"Shadow Request<br/>http://127.0.0.1:9080/_shadow/*"| R3
    end

    R1 -->|"同步主請求"| JSP["mock-legacy-jsp (Primary)<br/>Primary DB"]
    R2 -->|"同步寫入請求"| JSP
    R3 -->|"非同步唯讀鏡像 (/api/v1/*)"| SB["mock-springboot (Candidate)<br/>Shadow DB"]

    R1 -->|"role: primary"| K1[("Kafka 3.9.2<br/>shadow-diff-primary (4 partitions)")]
    R3 -->|"role: candidate"| K2[("Kafka 3.9.2<br/>shadow-diff-candidate (4 partitions)")]
    R2 -->|"非同步錄製"| K3[("Kafka 3.9.2<br/>shadow-diff-write-requests (1 partition)")]

    K3 --> WRW["write-replay-worker<br/>保序重播 + ID Mapping + 雙端 DB/SE 擷取"]
    WRW -->|"隔離重播 (/api/v1/*)"| SB
    JSP -.-> SE["mock-side-effects (18084)"]
    SB -.-> SE
    WRW -->|"shadow-diff-write-primary /<br/>shadow-diff-write-candidate (4 partitions)"| DE1
    WRW -->|"Consumer Group 分攤"| DE2

    subgraph DE["多實例 Diff Engine (共用 Consumer Group)"]
        DE1["diff-engine-1 (18083)<br/>Normalizer + 3D DeepDiff"]
        DE2["diff-engine-2 (18085)<br/>Normalizer + 3D DeepDiff"]
    end

    K1 --> DE1
    K1 --> DE2
    K2 --> DE1
    K2 --> DE2

    DE1 <-->|"Single-Key Lua 合流 / 逾時搶佔 / 統計"| REDIS[("Redis 7<br/>Shared Join Window & Stats")]
    DE2 <-->|"Single-Key Lua 合流 / 逾時搶佔 / 統計"| REDIS

    DE1 --> Report["reports/diff-results-&lt;instance&gt;.jsonl<br/>全叢集一致 GET /stats, /results & /report"]
    DE2 --> Report
```

### 1.2 單筆唯讀請求時序（Sequence）

```mermaid
sequenceDiagram
    autonumber
    participant C as 用戶端
    participant A1 as APISIX 主路由
    participant P as Primary (mock-legacy-jsp)
    participant A2 as APISIX /_shadow/*
    participant S as Candidate (mock-springboot)
    participant K as Kafka 3.9.2 (4 Partitions)
    participant D as diff-engine (多實例)
    participant R as Redis 7

    C->>A1: GET /legacy/api/orders/1001
    Note over A1: 1. request-id 注入 X-Request-Id<br/>2. proxy-rewrite 設 Accept-Encoding: identity
    par 主路徑（同步回應）
        A1->>P: 轉發請求 + X-Request-Id
        P-->>A1: HTTP 200 (JSON / HTML)
        A1-->>C: 回傳 Primary 回應 + X-Request-Id
        A1--)K: 非同步寫入 shadow-diff-primary
    and 影子路徑（非同步隔離）
        A1--)A2: proxy-mirror 複製請求至 127.0.0.1:9080/_shadow/...
        Note over A2: ip-restriction 僅放行 127.0.0.1<br/>proxy-rewrite 改寫為 /api/v1/...
        A2->>S: 轉發 Candidate 請求 + X-Request-Id
        S-->>A2: HTTP 200 / 500 / 逾時
        A2--)K: 非同步寫入 shadow-diff-candidate
    end
    K->>D: Consumer Group 分攤消費雙主題
    D->>R: Single-Key Lua 原子以 X-Request-Id 合流並寫入叢集統計
    D->>D: 正規化與語意比對，產出 Diff Verdict
```

---

## 2. `proxy-mirror` 核心設計機制

在 [conf/apisix.yaml](conf/apisix.yaml) 與 [conf/config.yaml](conf/config.yaml) 中，透過以下四項設計讓 `proxy-mirror` 既能零侵入採集 **Candidate** 回應，又不會拖累或污染 **Primary**：

1. **內部迴圈採集（Loopback Shadow Route）**：
   - APISIX 原生 `proxy-mirror` 會直接丟棄鏡像上游的回應內容。
   - 本架構將 `proxy-mirror` 的目標設為 `http://127.0.0.1:9080` 並搭配 `path: "/_shadow"` 與 `path_concat_mode: "prefix"`，讓 **Shadow Request** 重新進入 APISIX 的 `/_shadow/*` 採集路由，藉此觸發第二組 `kafka-logger` 完整擷取 **Candidate** 的 `status`、`headers` 與 `body`（見 [ADR-0002](docs/adr/0002-loopback-shadow-route-for-zero-intrusion.md)）。
2. **外掛執行優先級調整（`_meta.priority`）**：
   - APISIX 預設優先級為 `request-id` (11010) > `proxy-mirror` (1010) > `proxy-rewrite` (1008)。
   - 主路由透過 `proxy-rewrite` 強制將 `Accept-Encoding` 設為 `identity`，避免上游回傳 gzip 壓縮內容干擾比對；因此必須在 `proxy-mirror` 顯式設定 `_meta.priority: 1000`，確保先完成請求標頭正規化再複製鏡像。
3. **寫入護欄與非同步錄製**：
   - `POST`、`PUT`、`DELETE` 請求由獨立的 `order-write-primary-only` 路由承接，**嚴禁掛載 `proxy-mirror`**，從閘道層杜絕線上雙重寫入；改以 `kafka-logger` 非同步錄製請求內容與 **Primary** 回應至單一 Partition 主題 `shadow-diff-write-requests`，交由 `write-replay-worker` 於隔離環境保序重播。
   - `/_shadow/*` 路由掛載 `ip-restriction`（僅允許 `127.0.0.1`），防止外部直接呼叫影子路徑。
4. **超時與背壓隔離**：
   - [conf/config.yaml](conf/config.yaml) 將 `proxy-mirror.timeout` 收緊為 `connect: 500ms`、`read: 2000ms`、`send: 500ms`，即使 **Candidate** 延遲 5 秒或回傳 HTTP 500，**Primary** 仍可於毫秒級正常回應。
   - `kafka-logger` 採用預設日誌結構搭配 `log_format_extra`（`role: "primary"` / `"candidate"`）與 `include_req_body` / `include_resp_body`（上限 `524288` bytes），避免覆寫 `log_format` 導致回應內文遺失；Kafka 斷線時則受 `max_pending_entries` 保護不發生 OOM。

---

## 3. 確保 Legacy JSP 與 Spring Boot 完全比對的機制

1. **全鏈路關聯鍵（`X-Request-Id`）與跨實例 Redis 合流視窗**：
   - `request-id` 在請求進入閘道時立即產生 UUID 並注入 `X-Request-Id` 標頭，貫穿 **Primary**、**Shadow Request**、**Candidate** 與多 Partition Kafka 主題。
   - 多實例 `diff-engine`（[diff-engine/app.py](diff-engine/app.py) 與 [diff-engine/state_store.py](diff-engine/state_store.py)）共用 Redis 7 維護 `JOIN_TTL_SECONDS`（預設 15 秒）滑動視窗，透過單鍵 Lua Script 與補償清理（見 [ADR-0003](docs/adr/0003-single-key-lua-redis-join-window.md) 與 [redis-join-scaling-spec.md](docs/specs/redis-join-scaling-spec.md)）確保跨實例 Exactly-Once 配對與原子逾時搶佔，逾時未配對則僅產出一筆 `SHADOW_MISSING_OR_TIMEOUT`。
   - 所有實例將統計計數與最新結果集中寫入 Redis，呼叫任一實例（`18083` / `18085`）的 `/stats`、`/results`、`/report`、`/reset` 皆維持全叢集一致。
2. **異質路由與格式正規化（Normalizer）**：
   - **JSON vs. JSON（`/legacy/api/orders/*` ↔ `/api/v1/orders/*`）**：直接解析 JSON，遞迴剔除 `serverTime`、`traceId`、`generatedAt` 等非確定性雜訊欄位。
   - **JSP HTML vs. JSON（`/legacy/order/detail.jsp` ↔ `/api/v1/order/detail`）**：主路由照常回傳舊版 JSP HTML 表格；影子路由經 `proxy-rewrite` 改寫路徑至 Spring Boot REST API；`diff-engine` 依 URI 自動套用 BeautifulSoup CSS Selector 抽取 `orderId`、`amount`、`status` 後轉為標準 JSON 再比對。
3. **分級 Diff Verdict**：
   - `EXACT_MATCH`：HTTP 狀態碼與所有業務欄位完全一致。
   - `NOISE_ONLY_DIFF`：僅在數值型態/格式（如 `1000` vs `"1000.00"`）或動態雜訊存在可接受差異。
   - `BUSINESS_MISMATCH`：狀態碼不符或核心業務欄位值/結構差異，精確記錄差異路徑並按實例寫入 `reports/diff-results-<instance>.jsonl`。
4. **Write 非同步重播與三維度一致性比對**：
   - `write-replay-worker`（[write-replay-worker/worker.py](write-replay-worker/worker.py)）依序消費 `shadow-diff-write-requests`，持久化維護 `primary_id ↔ candidate_id` 映射表（`id_mapping.db`）以改寫後續 `PUT`/`DELETE` 路徑與內文主鍵，重播至隔離的 **Candidate** 並擷取 [mock-side-effects](mock-side-effects/app.py) 記錄的外部副作用 Payload，同時查詢 **Primary** DB 與 Shadow DB 資料列，送往 `shadow-diff-write-primary` / `shadow-diff-write-candidate`。
   - `diff-engine` 針對 Write 事件執行三維度比對（`http`、`db`、`side_effects`），自動剔除時間戳雜訊與正規化映射主鍵差異，並透過 `/stats`、`by_traffic_type`、`/results` 與 `/report` 分別輸出 Read 與 Write 指標。

---

## 4. 新舊系統切換策略（Migration & Cutover）

透過本架構可將「驗證」與「切換」拆成可量化、可回滾的四個階段：

| 階段 | APISIX 路由與外掛策略 | 切換準則（Go / No-Go） |
| :--- | :--- | :--- |
| **1. 低比例影子驗證** | 維持 `legacy-jsp-upstream` 為唯一對外上游，設定 `proxy-mirror.sample_ratio: 0.1 ~ 0.2` 抽樣比對。 | 確認 `mock-springboot` / 新系統無異常錯誤與連線池瓶頸。 |
| **2. 全量影子比對** | 將 `sample_ratio` 調升至 `1`，涵蓋所有核心唯讀查詢端點（含 JSON 與 JSP HTML）。 | `X-Request-Id` 配對率 >= 99.5%、`BUSINESS_MISMATCH` 為 0（或已修正完畢）。 |
| **3. 唯讀金絲雀切流** | 在主查詢路由引入 `traffic-split` 外掛，逐步將真實 GET 流量（5% → 25% → 50% → 100%）切往 `springboot-upstream`。 | 觀察新系統 P99 延遲、錯誤率正常；異常時可於秒級將權重切回 `legacy-jsp-upstream`。 |
| **4. 寫入灰階切換與全量退場** | 於 `order-write-primary-only` 套用 `traffic-split`（[conf/apisix-stage4-canary.yaml](conf/apisix-stage4-canary.yaml)），先以 `X-Canary-Write: always` 驗證，再逐步放量（5% → 25% → 50% → 100%）切往 `springboot-upstream`，同時維持 **Candidate** DB → **Primary** DB 反向 CDC 護欄；確認穩定後移除 `proxy-mirror` 與 `/_shadow/*` 路由。 | Read/Write **Diff Verdict** 皆為零 `BUSINESS_MISMATCH`、反向 CDC 零資料遺失且回滾演練通過後，**Primary** 進入唯讀封存或正式下線。 |

---

## 5. Stage 4 灰階切寫（`traffic-split`）與反向 CDC 回滾護欄

在完成 Read **Shadow Request** 比對與 Write 錄製重播三維度比對（HTTP + DB State + Side-Effect）且確認所有 **Diff Verdict** 均無 `BUSINESS_MISMATCH` 後，即可進入 Stage 4 真實寫入流量切換。本階段嚴禁開啟 `proxy-mirror` 雙寫，改採 **APISIX `traffic-split` 灰階切寫 + 反向 CDC 同步護欄**，確保觀察期內發生任何異常都能在秒級將寫入權重切回 **Primary** 且零資料遺失。

### 5.1 Stage 4 切寫與反向同步拓樸（Topology）

```mermaid
flowchart LR
    Client["用戶端 / 測試流量"] -->|"POST / PUT / DELETE<br/>/legacy/api/orders*"| APISIX

    subgraph APISIX["Apache APISIX Standalone (conf/apisix-stage4-canary.yaml)"]
        W["order-write-primary-only<br/>request-id → proxy-rewrite → traffic-split<br/>(嚴禁掛載 proxy-mirror，並移除 kafka-logger 避免重播迴圈)"]
    end

    W -->|"預設權重 (95% → 0%)<br/>或秒級回滾 (100%)"| P["mock-legacy-jsp (Primary)"]
    W -->|"X-Canary-Write: always<br/>或灰階權重 (5% → 100%)"| C["mock-springboot (Candidate)"]

    P --> PDB[("Primary DB<br/>id_seq: 10001+")]
    C --> CDB[("Candidate DB<br/>id_seq: 50001+")]

    CDB -.->|"反向 CDC / Reverse Sync Guardrail<br/>POST / PUT / DELETE 同步回寫"| PDB
```

### 5.2 切流、觀察與秒級回滾時序（Sequence）

```mermaid
sequenceDiagram
    autonumber
    participant Ops as 維運 / 發布工程師
    participant APISIX as APISIX (traffic-split)
    participant C as Candidate (mock-springboot)
    participant CDB as Candidate DB
    participant Sync as Reverse CDC Guardrail
    participant PDB as Primary DB
    participant P as Primary (mock-legacy-jsp)

    Ops->>Sync: 1. 正向 CDC 追平後開啟 Candidate DB → Primary DB 反向同步
    Ops->>APISIX: 2. 套用 conf/apisix-stage4-canary.yaml (Header 測試 + 低比例權重)
    APISIX->>C: 3. 灰階寫入請求 (POST / PUT / DELETE)
    C->>CDB: 4. 寫入 Candidate DB (使用獨立號段 50001+，避免主鍵衝突)
    CDB-->>Sync: 5. 偵測新增 / 更新 / 刪除變更
    Sync->>PDB: 6. 反向同步回寫至 Primary DB (零主鍵衝突、零資料遺失)
    alt 觀察期內發生異常（觸發秒級回滾）
        Ops->>APISIX: 7. 執行 canary_traffic_split.py --rollback (100% 權重切回 Primary)
        APISIX->>P: 8. 後續 GET / POST / PUT / DELETE 立即切回 Primary
        P->>PDB: 9. 正常讀取／更新先前於 Candidate 建立且已反向同步之訂單
    else 觀察期指標全數達標
        Ops->>APISIX: 10. 逐步調升 Candidate 權重 (5% → 25% → 50% → 100%)
    end
```

### 5.3 操作步驟與工具

1. **前置追平與號段隔離**：
   - 切流前以基準快照或正向 CDC 將 **Candidate** DB 與 **Primary** DB 追平。
   - **Primary** 與 **Candidate** 採用互不重疊的自增主鍵號段（PoC 中 **Primary** 為 `10001+`、**Candidate** 為 `50001+`；生產環境採奇偶步長、獨立號段或 UUID / Snowflake），從源頭杜絕反向同步時的主鍵衝突。
2. **停止寫入重播並開啟反向同步護欄**：
   - 進入 Stage 4 前必須先停止 `write-replay-worker`，並於 [conf/apisix-stage4-canary.yaml](conf/apisix-stage4-canary.yaml) 的 `order-write-primary-only` 路由移除 `kafka-logger` 寫入錄製外掛，避免切往 **Candidate** 的真實寫入再次被錄製並重複重播形成重播迴圈。
   - 透過 [scripts/reverse_sync_guardrail.py](scripts/reverse_sync_guardrail.py)（支援 `--watch --interval 1.0 --state-file ...` 持續輪詢模式；生產環境對應雙向防迴圈 CDC，例如 Debezium + 來源標記過濾）在初始化時鎖定基準快照，持續將 **Candidate** DB 新增／更新／刪除的變更回寫至 **Primary** DB，不覆蓋未異動之基準列與僅由 **Primary** 產生的資料列，遇主鍵衝突時則直接略過並告警。
3. **套用 `traffic-split` 灰階切流組態**：
   - 預設階段（Stage 1～3）維持 [conf/apisix.yaml](conf/apisix.yaml) 不變；進入 Stage 4 時可透過 `APISIX_CONFIG_FILE=./conf/apisix-stage4-canary.yaml docker compose up -d apisix` 切換至 [conf/apisix-stage4-canary.yaml](conf/apisix-stage4-canary.yaml)，或以 [scripts/canary_traffic_split.py](scripts/canary_traffic_split.py) 動態調整比例：
     - 條件導流：`X-Canary-Write: always` 導向 `springboot-upstream`（**Candidate**）供內部驗證。
     - 權重放量：`python3 scripts/canary_traffic_split.py --candidate-weight 5`（預設初始比例為 `5%` **Candidate** / `95%` **Primary**，依序逐步調整 `5% → 25% → 50% → 100%`）。
   - **Candidate** 服務於 Stage 4 同時相容 `/legacy/api/orders*` 與 `/api/v1/orders*` 路徑，確保 APISIX `traffic-split` 直接切往 `springboot-upstream` 時無需額外改寫主路由 URI。
4. **秒級無損回滾**：
   - 異常發生時執行 `python3 scripts/canary_traffic_split.py --rollback`，將 `traffic-split` 權重瞬間調為 **Candidate** `0` / **Primary** `100` 並停用測試 Header 導流規則。
   - 由於觀察期間 **Candidate** 寫入皆已透過反向同步寫回 **Primary** DB，切回後 **Primary** 可立即讀取、修改該筆訂單並繼續建立新訂單，維持零資料遺失。
   - 可透過 [scripts/verify_canary_cutover_rollback.py](scripts/verify_canary_cutover_rollback.py) 執行端到端灰階切流、反向同步與秒級回滾回歸驗證。

### 5.4 Stage 4 切換與放量 Go / No-Go 準則

| 檢核面向 | 指標 / 條件 | Go 準則（必須全數滿足） | No-Go / 立即回滾條件 |
| :--- | :--- | :--- | :--- |
| **Read 影子比對** | Read **Shadow Request** 之 **Diff Verdict**（`/stats` `by_traffic_type.read`） | `BUSINESS_MISMATCH == 0`，且 `X-Request-Id` 配對率 >= 99.5% | 出現任何未解釋之 `BUSINESS_MISMATCH` 或配對率低於 99.5% |
| **Write 三維度比對** | Write 重播 HTTP + DB State + Side-Effect **Diff Verdict**（`/stats` `by_traffic_type.write`） | `BUSINESS_MISMATCH == 0`，且真實外部端點呼叫數 `real_external_calls == 0` | 任一維度（HTTP / DB / Side-Effect）出現 `BUSINESS_MISMATCH` |
| **反向 CDC 護欄健康度** | **Candidate** DB → **Primary** DB 同步延遲與衝突數 | 同步延遲 < 1 秒、`id_collisions == 0`、抽樣資料列 100% 一致 | 反向同步中斷、延遲持續攀升或發生主鍵衝突 |
| **服務穩定性** | **Candidate** Write 5xx 錯誤率與 P99 延遲 | 5xx 錯誤率 < 0.1%，P99 延遲不劣於 **Primary** 基準值 20% | 5xx 突增、逾時或 P99 顯著劣化 |
| **回滾演練驗證** | 秒級回滾至 100% **Primary** 後之讀寫連續性 | `verify_canary_cutover_rollback.py` 驗證通過，回滾後於 **Primary** 讀寫零資料遺失 | 回滾後資料遺失或 **Primary** 寫入異常 |
