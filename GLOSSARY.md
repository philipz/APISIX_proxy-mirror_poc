# Shadow Diff PoC

本詞彙表定義 Apache APISIX 流量鏡像與非同步差異比對 PoC 的標準領域語言，確保組態、程式碼與比對報告使用一致的術語。

## Language

**Primary**:
對外提供實際服務回應的既有系統（舊版 JSP 服務），其回應直接返回給用戶端，日誌角色標記為 `primary` 並寫入 `shadow-diff-primary` 主題。
_Avoid_: 舊系統、主系統、Main、Legacy（於架構與日誌語境中）

**Candidate**:
作為遷移驗證對象的新版系統（Spring Boot 服務），僅接收唯讀鏡像流量且其回應不回傳給用戶端，日誌角色標記為 `candidate` 並寫入 `shadow-diff-candidate` 主題。
_Avoid_: 新系統、影子系統、Target

**Shadow Request**:
由 APISIX `proxy-mirror` 外掛依 **Primary** 請求複製產生，並導向內部迴圈採集路由 `/_shadow/*` 的非同步唯讀子請求。
_Avoid_: 鏡像子請求、副本請求、Mirror Call

**Diff Verdict**:
比對引擎針對同一 `X-Request-Id` 合流後對 **Primary** 與 **Candidate** 回應產出的差異判定結論，分為 `EXACT_MATCH`、`NOISE_ONLY_DIFF`、`BUSINESS_MISMATCH` 與 `SHADOW_MISSING_OR_TIMEOUT`。
_Avoid_: 比對狀態、差異結果、Check Result
