# APISIX Shadow Diff PoC 執行與 Read / Write 驗測指南

本文件說明 `apisix_poc` 專案的完整 PoC 執行步驟與 Read／Write 分段驗測 SOP，涵蓋環境啟動、Read 唯讀鏡像比對、Write 非同步錄製重播三維度比對、Stage 4 灰階切寫與秒級回滾、單元測試及效能壓測。

> 架構設計與切換策略請先參閱 [arch.md](../arch.md) 與 [GLOSSARY.md](../GLOSSARY.md)。

---

## 一、PoC 整體執行階段總覽

| 階段 | 目標 | 核心機制 | 主要驗證腳本 |
| :--- | :--- | :--- | :--- |
| **Phase 0：環境啟動** | 啟動 7 個服務容器並確認 5 個 Kafka 主題就緒 | Docker Compose + Kafka 3.9.2 KRaft | `docker compose up -d --build` |
| **Phase 1：Read 鏡像驗證** | 驗證 `GET` 請求零侵入鏡像、JSON/HTML 語意比對與故障隔離 | APISIX `proxy-mirror` + `/_shadow/*` 內部迴圈 | `scripts/verify_scenarios.py` |
| **Phase 2：Write 錄製重播與三維度 Diff** | 驗證 `POST/PUT/DELETE` 無雙寫錄製、保序重播、ID Mapping、Side-Effect 隔離與三維度比對 | `kafka-logger` → `write-replay-worker` → `diff-engine` | `scripts/verify_write_e2e_regression.py` |
| **Phase 3：Stage 4 灰階切寫與回滾** | 驗證 `traffic-split` 條件／權重切流、反向同步護欄與秒級無損回滾 | `conf/apisix-stage4-canary.yaml` + `reverse_sync_guardrail.py` | `scripts/verify_canary_cutover_rollback.py` |
| **Phase 4：單元測試與壓測** | 驗證全專案單元測試與高併發／Kafka 斷線背壓隔離 | `pytest`（38 項）+ `k6` | `pytest`、`scripts/k6_load_test.js` |

---

## 二、Phase 0：環境準備與啟動檢查

### 2.1 前置工具
- Docker 與 Docker Compose v2
- Python 3.12+
- `uv`（用於執行含第三方相依套件的 `pytest` 與 Stage 4 腳本）
- `curl`（手動驗證用）
- `k6`（選配，執行壓測劇本 6 時使用）

### 2.2 啟動所有服務

```bash
docker compose up -d --build
docker compose ps
```

確認以下 7 個容器皆為 `Up`（`poc-kafka` 為 `healthy`，`poc-kafka-init` 為初始化完成後退出）：

| 容器名稱 | 角色 | 本機埠號 | 用途說明 |
| :--- | :--- | :--- | :--- |
| `poc-apisix` | API Gateway | `9080` | 統一入口；預設掛載 `conf/apisix.yaml` |
| `poc-kafka` | Message Broker | `19092` | Kafka 3.9.2 KRaft，承載 Read/Write 雙端事件 |
| `poc-legacy-jsp` | **Primary** 舊系統 | `18081` | 舊版訂單服務，連接 Primary DB（ID 號段 `10001+`） |
| `poc-springboot` | **Candidate** 新系統 | `18082` | 新版訂單服務，連接 Shadow DB（ID 號段 `50001+`），含 `/_mock/behavior` 故障注入 |
| `poc-diff-engine` | 比對引擎 | `18083` | 滑動視窗合流、JSON/HTML 正規化、Write 三維度 Diff 與報表 API |
| `poc-side-effects` | 外部副作用 Mock | `18084` | 擷取 Primary/Candidate 外部呼叫 Payload，隔離真實外部動作 |
| `poc-write-replay-worker` | Write 重播 Worker | （無對外埠） | 消費 `shadow-diff-write-requests`、維護 `id_mapping.db`、重播並查詢雙端 DB |

### 2.3 檢查 Kafka 主題與服務健康度

```bash
# 1. 確認 5 個 Kafka 主題皆已建立，且 shadow-diff-write-requests 為 PartitionCount: 1（確保全域 FIFO）
docker exec poc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec poc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic shadow-diff-write-requests

# 2. 確認各服務 API 回應正常
curl -s http://127.0.0.1:18082/_mock/stats
curl -s http://127.0.0.1:18083/stats
curl -s http://127.0.0.1:18084/_side-effects/stats
```

---

## 三、Phase 1：Read 唯讀鏡像驗測步驟

Read 路由（`/legacy/api/orders/*` 與 `/legacy/order/detail.jsp`）透過 APISIX `proxy-mirror` 將請求複製至內部 `/_shadow/*` 路由，雙端各自以 `kafka-logger` 寫入 `shadow-diff-primary` 與 `shadow-diff-candidate`，由 `diff-engine` 依 `X-Request-Id` 配對比對。

### 3.1 自動化驗測（劇本 1–5）

```bash
python3 scripts/verify_scenarios.py
```

此腳本會依序驗證：
1. **劇本 1（JSON 等價）**：`GET /legacy/api/orders/1001` → 預期 `EXACT_MATCH`。
2. **劇本 2a（僅格式雜訊差異）**：將 Candidate 切換至 `noise` 模式（例如數值 `1000` vs `"1000.00"`）→ 預期 `NOISE_ONLY_DIFF`。
3. **劇本 2b（業務欄位差異）**：將 Candidate 切換至 `mismatch` 模式 → 預期 `BUSINESS_MISMATCH` 且記錄精確差異路徑。
4. **劇本 3（JSP HTML vs JSON 語意比對）**：`GET /legacy/order/detail.jsp?id=1001` → Primary 回傳 HTML、Candidate 經 `proxy-rewrite` 改寫至 `/api/v1/order/detail` 回傳 JSON，經正規化後預期 `EXACT_MATCH`。
5. **劇本 4（故障與逾時隔離）**：Candidate 切換為 `slow`（延遲 5 秒）或 `error`（HTTP 500）時，Primary 仍維持毫秒級 `200 OK`，且 Diff Engine 正確回報 `SHADOW_MISSING_OR_TIMEOUT` 或 `BUSINESS_MISMATCH`。
6. **劇本 5（寫入保護）**：發送 `POST` 至寫入路由，確認不會觸發即時 `proxy-mirror`。

### 3.2 手動 `curl` 驗證範例

```bash
# 1. 重置比對引擎與 Candidate 行為（恢復 match 模式）
curl -s -X POST http://127.0.0.1:18082/_mock/reset
curl -s -X POST http://127.0.0.1:18083/reset

# 2. 發送 JSON 唯讀查詢（記下回應標頭的 X-Request-Id）
curl -i http://127.0.0.1:9080/legacy/api/orders/1001

# 3. 發送 JSP HTML 唯讀查詢
curl -i "http://127.0.0.1:9080/legacy/order/detail.jsp?id=1001"

# 4. 注入業務差異測試（可選值：match | noise | mismatch | db_mismatch | side_effect_mismatch | slow | error）
curl -s -X POST http://127.0.0.1:18082/_mock/behavior \
  -H "Content-Type: application/json" \
  -d '{"mode":"mismatch"}'
curl -i http://127.0.0.1:9080/legacy/api/orders/1001

# 5. 查看 Read 比對統計與明細
curl -s "http://127.0.0.1:18083/stats" | python3 -m json.tool
curl -s "http://127.0.0.1:18083/results?traffic_type=read&limit=10" | python3 -m json.tool

# 6. 測完記得恢復 match 模式
curl -s -X POST http://127.0.0.1:18082/_mock/behavior \
  -H "Content-Type: application/json" \
  -d '{"mode":"match"}'
```

---

## 四、Phase 2：Write 非同步錄製、重播與三維度 Diff 驗測步驟

Write 路由（`order-write-primary-only`：`POST` / `PUT` / `DELETE`）**嚴禁掛載 `proxy-mirror`**，改以 `kafka-logger` 非同步錄製至單一 Partition 主題 `shadow-diff-write-requests`。由 `write-replay-worker` 保序消費、執行 `primary_id ↔ candidate_id` 映射與隔離重播、擷取 `mock-side-effects` 副作用並主動查詢雙端 DB，再送往 `diff-engine` 進行 **HTTP + DB State + Side-Effect 三維度比對**。

### 4.1 一鍵端到端回歸驗測（推薦）

```bash
PYTHONPATH=. python3 scripts/verify_write_e2e_regression.py
```

通過時會輸出 `ALL WRITE E2E REGRESSION CHECKS PASSED!`，涵蓋四個檢核階段：
1. **Baseline 快照重置**：透過 `scripts/init_shadow_db.py` 將 Primary DB 與 Shadow DB 同步還原為相同初始資料，並清空 Mock 狀態、Side-Effect 紀錄與 Diff Engine 統計。
2. **正向回歸（零 `BUSINESS_MISMATCH`）**：
   - Read：`EXACT_MATCH` + `NOISE_ONLY_DIFF`。
   - Write 完整生命週期鏈：`POST /legacy/api/orders`（Primary 產生 `10001+`、Candidate 產生 `50001+` 並寫入 `id_mapping.db`）→ `PUT /legacy/api/orders/{primary_id}`（自動改寫路徑與 Body 主鍵）→ `DELETE /legacy/api/orders/{primary_id}`（確認 Shadow DB 該列已刪除），三筆皆須為 `EXACT_MATCH`（或 `NOISE_ONLY_DIFF`）。
3. **負向差異注入（驗證三維度偵測能力）**：
   - `mismatch`：驗證捕獲 `root['http']` 差異。
   - `db_mismatch`：HTTP 與 Side-Effect 相同但 DB 持久化欄位不同，驗證精準捕獲 `root['db']` 差異。
   - `side_effect_mismatch`：HTTP 與 DB 相同但外部副作用 Payload 不同，驗證精準捕獲 `root['side_effects']` 差異。
4. **統計與隔離檢核**：確認 `/stats` 的 `by_traffic_type.read` 與 `by_traffic_type.write` 計數正確、`/report` 列出正確 mismatch 數量，且 `mock-side-effects` 的 `real_external_calls == 0`。

### 4.2 分段專項驗證腳本（逐層除錯用）

若一鍵回歸失敗，可依序執行下列分段腳本定位問題層級：

```bash
# 1. 閘道錄製層：確認 Write 不觸發 proxy-mirror、Kafka 單一 Partition 且嚴格 FIFO
python3 scripts/verify_write_recording.py

# 2. 重播與 DB 比對層：確認 Baseline 重置、Worker 重播與雙端 DB State 比對
PYTHONPATH=. python3 scripts/verify_write_replay.py

# 3. ID Mapping 與狀態鏈：確認自增主鍵映射表與 POST -> PUT -> DELETE 鏈路
PYTHONPATH=. python3 scripts/verify_id_mapping_chain.py

# 4. 外部副作用隔離與三維度 Diff：確認 real_external_calls == 0 與 Side-Effect 比對
PYTHONPATH=. python3 scripts/verify_side_effects.py
```

### 4.3 手動 `curl` 驗證 Write 完整鏈路

```bash
# 1. 重置 Baseline DB、Mock、Side-Effects 與 Diff Engine
curl -s -X POST http://127.0.0.1:18081/_admin/reset-db
curl -s -X POST http://127.0.0.1:18082/_admin/reset-db
curl -s -X POST http://127.0.0.1:18082/_mock/reset
curl -s -X POST http://127.0.0.1:18084/_side-effects/reset
curl -s -X POST http://127.0.0.1:18083/reset

# 2. 建立訂單（POST）：記下回應中的 orderId（例如 10001）與 X-Request-Id
curl -i -X POST http://127.0.0.1:9080/legacy/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerName":"Manual-Test","amount":1500,"tax":75,"total":1575,"status":"CREATED","items":[{"sku":"SKU-01","qty":3,"price":500}]}'

# 3. 修改訂單（PUT）：將下方 10001 替換為上一步實際回傳的 orderId
curl -i -X PUT http://127.0.0.1:9080/legacy/api/orders/10001 \
  -H "Content-Type: application/json" \
  -d '{"orderId":"10001","customerName":"Manual-Test","amount":2200,"tax":110,"total":2310,"status":"PAID","items":[{"sku":"SKU-01","qty":2,"price":1100}]}'

# 4. 刪除訂單（DELETE）
curl -i -X DELETE http://127.0.0.1:9080/legacy/api/orders/10001

# 5. 等待 1~2 秒後，查看 Write 三維度比對結果與報表
curl -s "http://127.0.0.1:18083/results?traffic_type=write&limit=10" | python3 -m json.tool
curl -s "http://127.0.0.1:18083/report" | python3 -m json.tool

# 6. 確認外部副作用皆導向 Mock（real_external_calls 必為 0）
curl -s "http://127.0.0.1:18084/_side-effects/stats" | python3 -m json.tool

# 7. 查看 Worker 記錄的 primary_id <-> candidate_id 映射表
docker exec poc-write-replay-worker python -c \
  "import sqlite3; print(sqlite3.connect('/data/worker/id_mapping.db').execute('SELECT * FROM id_mappings').fetchall())"
```

---

## 五、Phase 3：Stage 4 灰階切寫與秒級回滾驗測步驟

完成 Phase 1 與 Phase 2 且確認 Read／Write 皆無未解釋之 `BUSINESS_MISMATCH` 後，即可驗證 Stage 4 的 `traffic-split` 灰階切寫、反向同步護欄（Candidate DB → Primary DB）與秒級無損回滾。

### 5.1 Offline 模式驗測（不動線上容器）

在獨立進程與臨時 SQLite DB 內完整演練 `5%` 灰階放量、`X-Canary-Write: always` 條件導流、反向同步與 `--rollback` 秒級回滾：

```bash
uv run --with fastapi --with httpx --with pyyaml \
  python3 scripts/verify_canary_cutover_rollback.py
```

### 5.2 Live 模式驗測 SOP（真實切換 APISIX 並實測）

> **注意**：進入 Stage 4 前必須先停止 `write-replay-worker`，避免切往 Candidate 的真實寫入再次觸發重播迴圈；測試結束後請務必執行第 4 步復原。

```bash
# Step 1: 停止 write-replay-worker
docker compose stop write-replay-worker

# Step 2: 切換 APISIX 至 Stage 4 灰階切寫組態（conf/apisix-stage4-canary.yaml）
APISIX_CONFIG_FILE=./conf/apisix-stage4-canary.yaml docker compose up -d apisix
sleep 3

# Step 3: 執行 Live APISIX 灰階寫入驗證（以 X-Canary-Write: always 實打 POST -> PUT -> DELETE 與 GET）
uv run --with fastapi --with httpx --with pyyaml \
  python3 scripts/verify_canary_cutover_rollback.py --mode live

# Step 4: 測試完成後，立即恢復預設 Stage 1–3 組態並重啟 write-replay-worker
APISIX_CONFIG_FILE=./conf/apisix.yaml docker compose up -d apisix
docker compose start write-replay-worker
docker compose ps
```

通過時會輸出 `ALL LIVE STAGE 4 CANARY APISIX CHECKS PASSED!`。

### 5.3 灰階調權、反向同步與秒級回滾操作指令參考

```bash
# 調整 Candidate 灰階權重（5% -> 25% -> 50% -> 100%）
uv run --with pyyaml python3 scripts/canary_traffic_split.py --candidate-weight 25

# 異常時秒級無損回滾（Candidate 權重歸 0、100% 切回 Primary 並關閉測試 Header 規則）
uv run --with pyyaml python3 scripts/canary_traffic_split.py --rollback

# 啟動反向同步護欄持續輪詢（PoC 模擬 Candidate DB -> Primary DB 反向 CDC）
python3 scripts/reverse_sync_guardrail.py \
  --primary-db /path/to/primary.db \
  --candidate-db /path/to/candidate.db \
  --watch --interval 1.0
```

---

## 六、Phase 4：自動化單元測試與壓測

### 6.1 執行全套單元測試（Ticket 01–06，共 38 項）

```bash
uv run --with fastapi --with httpx --with deepdiff --with beautifulsoup4 \
  --with pyyaml --with pytest --with confluent-kafka \
  pytest -q
```

預期輸出：`38 passed`。

### 6.2 壓測與 Kafka 停機背壓隔離測試（劇本 6）

```bash
# 1. 常態壓測（觀察 APISIX 與 Primary 延遲）
k6 run scripts/k6_load_test.js

# 2. Kafka 停機背壓隔離測試：壓測期間暫停 Kafka，確認 Primary 回應不受影響且不發生 OOM
docker stop poc-kafka
k6 run scripts/k6_load_test.js
docker start poc-kafka
```

---

## 七、驗收判讀與常見排查（Troubleshooting）

### 7.1 Diff Verdict 判讀

| Verdict | 意義 | 處置建議 |
| :--- | :--- | :--- |
| `EXACT_MATCH` | HTTP 狀態碼、業務欄位（Write 另含 DB 列與 Side-Effect）完全一致 | 通過 |
| `NOISE_ONLY_DIFF` | 僅存在數值型態／格式差異（如 `1000` vs `"1000.00"`）或已知動態雜訊 | 可接受，視規範決定是否統一型別 |
| `BUSINESS_MISMATCH` | 狀態碼不符，或 `http`／`db`／`side_effects` 任一維度有實質差異 | 透過 `/report` 檢視 `diff` 差異路徑並修正 Candidate |
| `SHADOW_MISSING_OR_TIMEOUT` | 超過 `JOIN_TTL_SECONDS`（預設 15 秒）仍未收到配對事件 | 檢查 `poc-springboot`、`poc-write-replay-worker` 或 `poc-kafka` 日誌 |

### 7.2 常見問題排查

1. **執行 `verify_write_e2e_regression.py` 在負向測試遇到 `HTTP 422`**：
   - 多半是線上容器使用的是舊映像檔（尚未包含 `db_mismatch` 等新行為模式）。請重新執行 `docker compose up -d --build` 重建所有容器後再重跑。
2. **剛重建容器後立即執行 `verify_write_e2e_regression.py`，在 `[4]` 出現 Read 筆數多 1 筆**：
   - 原因是冷啟動時 `wait_for_services()` 的 `/warmup` 請求於 `POST /reset` 之後才被 Kafka consumer 消費。等容器熱機後直接再執行一次即可通過。
3. **本機直接執行 `pytest` 報 `ModuleNotFoundError: No module named 'fastapi'`**：
   - 本機預設 Python 環境未安裝測試相依套件，請改用第 6.1 節的 `uv run --with ... pytest -q` 指令執行。
4. **執行完 Stage 4 `--mode live` 後，後續 Write 請求沒有進入 `diff-engine`**：
   - 請確認是否已執行第 5.2 節 Step 4 切回 `conf/apisix.yaml` 並重啟 `poc-write-replay-worker`（Stage 4 組態刻意移除 `kafka-logger` 以避免重播迴圈）。
