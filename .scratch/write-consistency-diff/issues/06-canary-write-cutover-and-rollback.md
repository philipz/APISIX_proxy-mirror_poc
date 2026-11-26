# 06: Stage 4 灰階切寫（traffic-split）與反向 CDC 回滾護欄

**What to build:** 在 APISIX Write 路由建立支援灰階切流的 `traffic-split` 組態與驗證機制，並定義／驗證 **Candidate** DB 回寫至 **Primary** DB 的反向同步護欄流程與架構文件更新。當團隊準備將真實寫入流量從 **Primary** 逐步切往 **Candidate** 時，可先以特定測試條件或低比例灰階放量，並在觀察期內透過反向同步確保異常發生時能將 APISIX 權重秒級切回 **Primary** 且零資料遺失。

**Blocked by:** 05: 比對引擎 Write 指標區隔與端到端回歸驗證劇本

**Status:** ready-for-agent

- [ ] APISIX Write 路由具備可切換的 `traffic-split` 灰階切流組態，支援依測試 Header 或流量權重比例導向 **Candidate**。
- [ ] 灰階切寫觀察期間，透過 **Candidate** DB → **Primary** DB 反向同步驗證機制，確認由 **Candidate** 寫入的新資料可同步回 **Primary** DB。
- [ ] 將 `traffic-split` 權重瞬間調回 100% 導向 **Primary** 時，後續讀取與寫入操作皆可正常於 **Primary** 連續運作且無資料遺失。
- [ ] 系統架構文件已同步更新 Stage 4 寫入切流與回滾的完整流程與 Go / No-Go 準則。
