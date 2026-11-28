# Shadow Diff PoC

本詞彙表定義 Apache APISIX 流量鏡像、寫入非同步重播與高 QPS 差異比對 PoC 的標準領域語言，確保組態、程式碼與比對報告使用一致的術語。

## Language

**Primary**:
對外提供預設正式服務回應與資料寫入的既有系統，其 Read 與 Write 請求紀錄的角色皆標記為 `primary`。
_Avoid_: 舊系統、主系統、Main、Legacy（於架構與日誌語境中）

**Candidate**:
作為遷移驗證對象的新版系統；於影子驗證階段僅接收 Read **Shadow Request** 與隔離重播的 Write 流量且不對用戶端回傳，並於灰階切寫階段逐步承接真實寫入流量，其紀錄角色標記為 `candidate`。
_Avoid_: 新系統、影子系統、Target

**Shadow Request**:
由閘道依 **Primary** 唯讀請求非同步複製產生、導向 **Candidate** 以供比對且不影響用戶端回應的子請求。
_Avoid_: 鏡像子請求、副本請求、Mirror Call

**Join Window**:
以 `X-Request-Id` 暫存並等待同一筆請求的 **Primary** 與 **Candidate** 紀錄到齊、以便在時限內完成一次且僅一次配對的共享合流視窗；逾時未到齊者將由單一比對節點搶佔並判定為 `SHADOW_MISSING_OR_TIMEOUT`。
_Avoid_: 待配對快取、Pending Map、合流暫存區

**Diff Verdict**:
比對引擎針對同一 `X-Request-Id` 於 **Join Window** 合流後，對 **Primary** 與 **Candidate** 結果產出的差異判定結論，分為 `EXACT_MATCH`、`NOISE_ONLY_DIFF`、`BUSINESS_MISMATCH` 與 `SHADOW_MISSING_OR_TIMEOUT`。
_Avoid_: 比對狀態、差異結果、Check Result
