# 01: APISIX Write 錄製與 Kafka 單分區保序通路

**What to build:** 用戶端透過 APISIX Write 路由發送 `POST`、`PUT`、`DELETE` 請求時，閘道維持不掛載 `proxy-mirror`，僅將請求同步轉發給 **Primary** 並回傳結果，確保 **Candidate** 完全不會收到即時 HTTP 寫入請求；同時透過 `kafka-logger` 將請求標頭、請求主體、`X-Request-Id` 與 **Primary** 回應非同步寫入單一 Partition 的 Kafka Write 錄製主題，保證同一實體的操作依嚴格 FIFO 順序落盤。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 對 APISIX 發送 `POST`、`PUT`、`DELETE` 請求時，**Primary** 正常處理並回傳含 `X-Request-Id` 的回應，且 **Candidate** 無任何即時 HTTP 請求紀錄。
- [ ] Kafka Write 錄製主題已建立為單一 Partition，確保連續寫入請求嚴格依發送順序進入主題。
- [ ] 消費 Kafka Write 錄製主題時，每筆訊息皆完整包含 `X-Request-Id`、HTTP method、URI、請求標頭、請求主體與 **Primary** 回應狀態及內容。
