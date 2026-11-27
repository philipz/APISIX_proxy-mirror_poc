# 05: End-to-End Multi-Replica Read/Write Scaling Verification and Regression

**What to build:** 以 APISIX `9080` 為最高測試接縫，建立並執行多 Partition + 多實例比對引擎的端對端驗證，證明 Read（JSON 與 JSP HTML）與 Write（`POST → PUT → DELETE` 三維度比對）在高併發跨實例消費下具備正確合流、精準逾時與叢集一致統計，並驗證所有既有單元測試與回歸驗測腳本全數通過。

**Blocked by:** 04: Multi-Partition Kafka, Redis, and Multi-Replica Diff Engine Topology

**Status:** ready-for-agent

- [ ] 新增並執行多實例端對端驗測：從 APISIX `9080` 批量發送 Read 請求（含 JSON 與 JSP HTML，至少 200 筆）與完整 Write 請求鏈（`POST → PUT → DELETE`），驗證 Read 與 Write 跨實例 `X-Request-Id` 配對率 >= 99.5% 且總 **Diff Verdict** 數量嚴格等於請求數（0 重複判決）
- [ ] 驗證跨實例視圖一致性：同時查詢不同比對引擎實例的 `GET /stats` 與 `GET /report`，回傳的 Read/Write 計數與異常明細完全一致；呼叫任一實例 `POST /reset` 後所有實例統計皆歸零
- [ ] 驗證多實例逾時隔離：注入 **Candidate** 5 秒慢回應或單邊缺失，確認 **Primary** 維持正常 HTTP 200 且全叢集僅產出 1 筆包含正確 URI 與 `traffic_type` 的 `SHADOW_MISSING_OR_TIMEOUT`
- [ ] 驗證既有 Read 劇本驗測、Write 端到端回歸驗測、Stage 4 灰階切流與既有全專案單元測試於多實例 + Redis 架構下全數通過
- [ ] 補齊並更新驗測操作說明，記錄如何在 `feat/high-qps-arch` 分支啟動與驗證高 QPS 多實例拓樸
