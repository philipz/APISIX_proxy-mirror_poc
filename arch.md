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
        R2["路由 2: Write 安全路由 (POST/PUT/DELETE)<br/>僅 request-id，不掛載 proxy-mirror"]
        R3["路由 3 & 5: /_shadow/* 內部迴圈採集<br/>ip-restriction (127.0.0.1) → proxy-rewrite → kafka-logger"]
        R1 -.->|"Shadow Request<br/>http://127.0.0.1:9080/_shadow/*"| R3
    end

    R1 -->|"同步主請求"| JSP["mock-legacy-jsp (Primary)"]
    R2 -->|"同步寫入請求"| JSP
    R3 -->|"非同步唯讀鏡像 (/api/v1/*)"| SB["mock-springboot (Candidate)"]

    R1 -->|"role: primary"| K1[("Kafka 3.9.2<br/>shadow-diff-primary")]
    R3 -->|"role: candidate"| K2[("Kafka 3.9.2<br/>shadow-diff-candidate")]

    K1 --> DE["diff-engine (18083)<br/>TTL Join + Normalizer + DeepDiff"]
    K2 --> DE
    DE --> Report["reports/diff-results.jsonl<br/>GET /stats & GET /results"]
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
    participant K as Kafka 3.9.2
    participant D as diff-engine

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
    K->>D: 雙主題消費並以 X-Request-Id 合流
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
3. **寫入護欄與內部路由鎖定**：
   - `POST`、`PUT`、`DELETE` 請求由獨立的 `order-write-primary-only` 路由承接，**不掛載 `proxy-mirror`**，從閘道層杜絕雙重寫入。
   - `/_shadow/*` 路由掛載 `ip-restriction`（僅允許 `127.0.0.1`），防止外部直接呼叫影子路徑。
4. **超時與背壓隔離**：
   - [conf/config.yaml](conf/config.yaml) 將 `proxy-mirror.timeout` 收緊為 `connect: 500ms`、`read: 2000ms`、`send: 500ms`，即使 **Candidate** 延遲 5 秒或回傳 HTTP 500，**Primary** 仍可於毫秒級正常回應。
   - `kafka-logger` 採用預設日誌結構搭配 `log_format_extra`（`role: "primary"` / `"candidate"`）與 `include_req_body` / `include_resp_body`（上限 `524288` bytes），避免覆寫 `log_format` 導致回應內文遺失；Kafka 斷線時則受 `max_pending_entries` 保護不發生 OOM。

---

## 3. 確保 Legacy JSP 與 Spring Boot 完全比對的機制

1. **全鏈路關聯鍵（`X-Request-Id`）**：
   - `request-id` 在請求進入閘道時立即產生 UUID 並注入 `X-Request-Id` 標頭，貫穿 **Primary**、**Shadow Request**、**Candidate** 與兩個 Kafka 主題。
   - `diff-engine`（[diff-engine/app.py](diff-engine/app.py)）於 `JOIN_TTL_SECONDS`（預設 15 秒）滑動視窗內配對同一 `X-Request-Id`，逾時未配對則標記為 `SHADOW_MISSING_OR_TIMEOUT`。
2. **異質路由與格式正規化（Normalizer）**：
   - **JSON vs. JSON（`/legacy/api/orders/*` ↔ `/api/v1/orders/*`）**：直接解析 JSON，遞迴剔除 `serverTime`、`traceId`、`generatedAt` 等非確定性雜訊欄位。
   - **JSP HTML vs. JSON（`/legacy/order/detail.jsp` ↔ `/api/v1/order/detail`）**：主路由照常回傳舊版 JSP HTML 表格；影子路由經 `proxy-rewrite` 改寫路徑至 Spring Boot REST API；`diff-engine` 依 URI 自動套用 BeautifulSoup CSS Selector 抽取 `orderId`、`amount`、`status` 後轉為標準 JSON 再比對。
3. **分級 Diff Verdict**：
   - `EXACT_MATCH`：HTTP 狀態碼與所有業務欄位完全一致。
   - `NOISE_ONLY_DIFF`：僅在數值型態/格式（如 `1000` vs `"1000.00"`）或動態雜訊存在可接受差異。
   - `BUSINESS_MISMATCH`：狀態碼不符或核心業務欄位值/結構差異，精確記錄差異路徑並寫入 `reports/diff-results.jsonl`。

---

## 4. 新舊系統切換策略（Migration & Cutover）

透過本架構可將「驗證」與「切換」拆成可量化、可回滾的四個階段：

| 階段 | APISIX 路由與外掛策略 | 切換準則（Go / No-Go） |
| :--- | :--- | :--- |
| **1. 低比例影子驗證** | 維持 `legacy-jsp-upstream` 為唯一對外上游，設定 `proxy-mirror.sample_ratio: 0.1 ~ 0.2` 抽樣比對。 | 確認 `mock-springboot` / 新系統無異常錯誤與連線池瓶頸。 |
| **2. 全量影子比對** | 將 `sample_ratio` 調升至 `1`，涵蓋所有核心唯讀查詢端點（含 JSON 與 JSP HTML）。 | `X-Request-Id` 配對率 >= 99.5%、`BUSINESS_MISMATCH` 為 0（或已修正完畢）。 |
| **3. 唯讀金絲雀切流** | 在主查詢路由引入 `traffic-split` 外掛，逐步將真實 GET 流量（5% → 25% → 50% → 100%）切往 `springboot-upstream`。 | 觀察新系統 P99 延遲、錯誤率正常；異常時可於秒級將權重切回 `legacy-jsp-upstream`。 |
| **4. 寫入切換與全量退場** | 確認資料庫與異動邏輯一致後，將 `order-write-primary-only` 等寫入路由的 `upstream_id` 切換為 `springboot-upstream`，並移除 `proxy-mirror` 與 `/_shadow/*` 路由。 | 舊系統進入唯讀封存或正式下線。 |
