# 02: 隔離 Shadow DB 與最小可用 Write Replay Worker 端到端閉環

**What to build:** 建立獨立的 **Primary** DB 與 **Candidate** Shadow DB（含 Baseline 快照初始化機制），以及最小可用的 Write Replay Worker。當單筆具明確主鍵的 `POST` 或 `PUT` 請求進入 Kafka Write 錄製主題後，Worker 能依序消費並重播至隔離環境的 **Candidate**，於寫入完成後主動查詢雙端資料庫該筆資料列，將雙端 HTTP 回應與 DB 資料狀態送交比對引擎產出 Write 的 **Diff Verdict**（`EXACT_MATCH` 或 `BUSINESS_MISMATCH`）。

**Blocked by:** 01: APISIX Write 錄製與 Kafka 單分區保序通路

**Status:** ready-for-agent

- [ ] **Primary** DB 與 **Candidate** Shadow DB 可透過 Baseline 快照初始化腳本重置為完全一致的初始資料狀態。
- [ ] Write Replay Worker 能消費錄製主題並將請求重播至隔離的 **Candidate**，過程中不影響 **Primary** DB 資料。
- [ ] 重播完成後，Worker 能查詢雙端資料庫對應資料列，並與 HTTP 回應一併送入比對引擎以 `X-Request-Id` 合流。
- [ ] 當 **Candidate** 寫入邏輯與 **Primary** 一致時，比對報告產出 `EXACT_MATCH`；刻意造成雙端 DB 欄位或 HTTP 狀態差異時，比對報告準確產出 `BUSINESS_MISMATCH` 並指出差異路徑。
