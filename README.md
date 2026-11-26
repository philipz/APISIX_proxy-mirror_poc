# Apache APISIX Shadow Diff PoC

本專案實作 [Apache_APISIX_PoC.md](docs/Apache_APISIX_PoC.md) 規劃之流量鏡像與非同步差異比對 PoC：

- **APISIX Standalone (`apache/apisix:3.21.0-ubuntu`)**：`request-id` + `proxy-mirror`（內部迴圈路由 `/_shadow/*`）+ `kafka-logger`。
- **Kafka 3.9.2 KRaft (`apache/kafka:3.9.2`)**：雙主題 `shadow-diff-primary` / `shadow-diff-candidate`（參考 [ADR-0001](docs/adr/0001-pin-kafka-3-9-for-lua-resty-kafka.md)）。
- **Mock 服務**：`mock-legacy-jsp`（**Primary**）與 `mock-springboot`（**Candidate**，支援 `POST http://127.0.0.1:18082/_mock/behavior` 動態注入差異與故障）。
- **Diff Engine (`http://127.0.0.1:18083`)**：雙主題滑動視窗合流、JSON/HTML 正規化與差異判決（寫入 `reports/diff-results.jsonl`）。

## 快速啟動與驗證

```bash
# 1. 啟動所有容器
docker compose up -d --build

# 2. 執行劇本 1–5 與關聯率自動化驗證
python3 scripts/verify_scenarios.py

# 3. 劇本 6：k6 壓測（可搭配 docker stop poc-kafka 驗證背壓隔離）
k6 run scripts/k6_load_test.js
```
