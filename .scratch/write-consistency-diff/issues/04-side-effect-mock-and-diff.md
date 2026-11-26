# 04: 外部副作用隔離（Mock Adapter）與 Side-Effect Payload Diff

**What to build:** 在隔離驗證環境中將 **Candidate** 的外部依賴（如金流扣款、通知發送、Outbound MQ 事件）切換至 Mock／No-Op Adapter，並擷取 **Candidate** 預期發出的外部請求 Payload。Write Replay Worker 將該 Payload 一併送交比對引擎，完成「HTTP 回應 + DB 資料狀態 + 外部副作用 Payload」三維度比對，確保重播大量 Write 流量時對真實外部系統零副作用，同時能抓出事件或呼叫參數的邏輯不一致。

**Blocked by:** 02: 隔離 Shadow DB 與最小可用 Write Replay Worker 端到端閉環

**Status:** ready-for-agent

- [ ] **Candidate** 於隔離環境執行 Write 重播時，所有外部依賴呼叫皆導向 Mock／No-Op 端點，不會觸發任何真實外部請求。
- [ ] Worker 能擷取 **Candidate** 預期發出的外部副作用 Payload，並納入送往比對引擎的事件結構。
- [ ] 當 **Candidate** 預期發出的外部請求／事件 Payload 與 **Primary** 不一致時，比對引擎能回報 `BUSINESS_MISMATCH` 並標示副作用差異欄位。
