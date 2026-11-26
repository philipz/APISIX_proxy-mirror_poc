# 05: 比對引擎 Write 指標區隔與端到端回歸驗證劇本

**What to build:** 擴充比對引擎的結果報表與統計端點，正式區分 `READ` 與 `WRITE` 兩種流量類型的 **Diff Verdict** 統計計數與異常明細；同時建立可一鍵執行的端到端回歸驗證劇本，串聯「Baseline 快照重置 → 連續 `POST → PUT → DELETE` 正向驗證 → 刻意注入邏輯差異負向驗證 → 查驗統計與明細報告」，讓 Write 一致性驗證成為可重複執行的自動化品質閘門。

**Blocked by:** 03: 自增主鍵 ID Mapping 與連續寫入狀態鏈（POST → PUT → DELETE）, 04: 外部副作用隔離（Mock Adapter）與 Side-Effect Payload Diff

**Status:** ready-for-agent

- [ ] 比對引擎的統計 API 與輸出報表能清楚區分 `READ` 與 `WRITE` 的總筆數及各類 **Diff Verdict** 計數。
- [ ] 一鍵端到端回歸劇本可自動重置 Baseline 快照並依序執行正向與負向測試案例。
- [ ] 劇本執行結束後，正向案例（含 `POST → PUT → DELETE`）全數為 `EXACT_MATCH` 或 `NOISE_ONLY_DIFF`，負向差異案例（HTTP、DB 狀態或 Side-Effect 任一維度不符）皆準確標記為 `BUSINESS_MISMATCH`。
