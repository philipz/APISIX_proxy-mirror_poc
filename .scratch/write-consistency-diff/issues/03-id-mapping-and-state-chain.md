# 03: 自增主鍵 ID Mapping 與連續寫入狀態鏈（POST → PUT → DELETE）

**What to build:** 擴充 Write Replay Worker 維護 `primary_id ↔ candidate_id` 主鍵映射表，並於比對引擎支援主鍵映射與時間戳雜訊正規化。當 `POST` 建單在 **Primary** 與 **Candidate** 產生不同的資料庫自增主鍵時，後續重播的 `PUT` 與 `DELETE` 請求會自動將路徑與請求主體中的 `primary_id` 替換為對應的 `candidate_id`，使連續生命週期異動得以在隔離 Shadow DB 上正確執行並產出準確的 **Diff Verdict**。

**Blocked by:** 02: 隔離 Shadow DB 與最小可用 Write Replay Worker 端到端閉環

**Status:** ready-for-agent

- [ ] `POST` 建單在 **Primary** 與 **Candidate** 產生不同自增 ID 時，Worker 能正確記錄 `primary_id ↔ candidate_id` 映射關係。
- [ ] 後續針對該筆資源的 `PUT` 與 `DELETE` 重播，能自動替換 URI 路徑與請求主體中的主鍵為 `candidate_id` 並成功執行。
- [ ] DB 狀態比對能正規化忽略映射後的主鍵差異與系統時間戳（如建立／更新時間），使完整 `POST → PUT → DELETE` 序列最終獲得 `EXACT_MATCH` 或 `NOISE_ONLY_DIFF`。
