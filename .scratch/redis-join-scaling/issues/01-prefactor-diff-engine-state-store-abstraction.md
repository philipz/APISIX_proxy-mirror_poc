# 01: Prefactor Diff Engine State Store Abstraction

**What to build:** 將比對引擎原本內嵌於模組全域變數的待配對暫存、Read/Write 統計計數、比對結果與異常清單抽離為統一的狀態儲存介面，並實作行為完全等價的記憶體後端作為預設實作。此重構不改變任何外部 HTTP API 契約或 Read/Write 比對語意，讓後續切入 Redis 共享後端時無須改動核心比對邏輯。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 所有對待配對狀態、計數器、結果清單、異常清單與重置操作的讀寫皆經由統一的狀態儲存介面完成，比對引擎主流程不再直接存取散落的全域狀態容器
- [ ] 提供預設記憶體狀態儲存後端，並支援透過環境變數選擇儲存後端類型
- [ ] `GET /stats`（含 `by_traffic_type.read` 與 `write` 的計數與 `pending_count`）、`GET /results`（含 `traffic_type` 與 `verdict` 篩選）、`GET /report` 及 `POST /reset` 回應格式與既有契約 100% 一致
- [ ] 既有全部單元測試（涵蓋 Read 與 Write 情境）全數通過且無回歸錯誤
- [ ] 變更於 `feat/high-qps-arch` 分支完成，未更動 `main` 分支
