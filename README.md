# Apache APISIX Shadow Diff PoC

> **展示分支導覽**：本倉庫維護兩條對外展示分支以便對照架構演進——
> - `main`（目前分支）：**輕量單機 PoC 版**（單 Partition Kafka、單實例 In-Memory `diff-engine`，零額外依賴）。
> - `feat/high-qps-arch`：**高 QPS 多實例擴展版**（4 Partition Kafka + Redis 7 單鍵 Lua 共享合流視窗 + 雙實例 `diff-engine`）。切換指令：`git checkout feat/high-qps-arch`

本專案實作 [Apache_APISIX_PoC.md](docs/Apache_APISIX_PoC.md) 與 [arch.md](arch.md) 規劃之 Read 流量鏡像、Write 非同步錄製重播三維度比對與 Stage 4 灰階切寫 PoC：

- **APISIX Standalone (`apache/apisix:3.21.0-ubuntu`)**：
  - Read 路由：`request-id` + `proxy-mirror`（內部迴圈路由 `/_shadow/*`）+ `kafka-logger`。
  - Write 路由（`order-write-primary-only`）：嚴禁 `proxy-mirror`，改以 `request-id` + `kafka-logger` 非同步錄製至 `shadow-diff-write-requests`；Stage 4 灰階切寫組態見 [conf/apisix-stage4-canary.yaml](conf/apisix-stage4-canary.yaml)。
- **Kafka 3.9.2 KRaft (`apache/kafka:3.9.2`)**：Read 雙主題（`shadow-diff-primary` / `shadow-diff-candidate`）與 Write 錄製／快照主題（`shadow-diff-write-requests`（`partitions=1`）、`shadow-diff-write-primary`、`shadow-diff-write-candidate`）（參考 [ADR-0001](docs/adr/0001-pin-kafka-3-9-for-lua-resty-kafka.md)）。
- **Mock 服務與外部副作用隔離**：`mock-legacy-jsp`（**Primary** + Primary DB）、`mock-springboot`（**Candidate** + Shadow DB，支援 `POST http://127.0.0.1:18082/_mock/behavior` 動態注入差異與故障）與 `mock-side-effects`（`http://127.0.0.1:18084`）。
- **Write Replay Worker (`write-replay-worker`)**：單一 Partition 保序消費、`primary_id ↔ candidate_id` 映射改寫、隔離重播、Side-Effect Payload 擷取與雙端 DB 查詢。
- **Diff Engine (`http://127.0.0.1:18083`)**：Read/Write 雙流程滑動視窗合流、JSON/HTML 正規化、Write 三維度 Diff（HTTP + DB + Side-Effect）與 Read/Write 分開統計（`/stats`、`/results`、`/report`，寫入 `reports/diff-results.jsonl`）。

## 快速啟動與驗證

> 完整的 PoC 執行步驟、Read / Write 分段驗測 SOP、手動 `curl` 範例、Stage 4 `--mode live` 切換／復原流程與排查指南，請參閱 [docs/verification-guide.md](docs/verification-guide.md)。

```bash
# 1. 啟動所有容器
docker compose up -d --build

# 2. 執行 Read 劇本 1–5 與關聯率自動化驗證
python3 scripts/verify_scenarios.py

# 3. 執行 Write 三維度 E2E 回歸驗證（含 Baseline 重置、POST→PUT→DELETE、ID Mapping、Side-Effect 與負向差異）
PYTHONPATH=. python3 scripts/verify_write_e2e_regression.py

# 4. 執行 Stage 4 灰階切寫與秒級回滾驗證（預設 offline 模式；切換至 conf/apisix-stage4-canary.yaml 後可加 --mode live）
python3 scripts/verify_canary_cutover_rollback.py

# 5. 執行完整單元測試（tests/test_ticket_01..06_*.py）
uv run --with fastapi --with httpx --with deepdiff --with beautifulsoup4 --with pyyaml --with pytest --with confluent-kafka pytest -q

# 6. 劇本 6：k6 壓測（可搭配 docker stop poc-kafka 驗證背壓隔離）
k6 run scripts/k6_load_test.js
```
