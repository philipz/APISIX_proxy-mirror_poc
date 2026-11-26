以下是一份專為驗證 **「Apache APISIX 鏡像 \+ 非同步日誌匯流比對（request-id \+ proxy-mirror \+ kafka-logger \+ Kafka \+ 獨立 Diff Engine）」** 所設計的 **2 週（10 個工作天）PoC 實作計畫**。本計畫考量傳統 JSP 轉型 Angular \+ Spring Boot 的實務需求，並已將實作階段最容易踩雷的版本相容性與組態細節納入設計。

### **一、PoC 驗證目標與驗收標準（Exit Criteria）**

本 PoC 的目的在於以最低成本驗證該架構於真實遷移前的**功能正確性、副作用隔離度與閘道故障耐受度**。建議訂定以下量化驗收門檻作為進入正式導入的 Go/No-Go 依據：

| 驗證構面 | 核心驗證項目 | 驗收門檻（Pass Criteria） |
| :---- | :---- | :---- |
| 全鏈路關聯 | request-id 標頭同時貫穿舊 JSP、新 Spring Boot 與兩條 Kafka 主題 | 抽樣 1,000 筆查詢請求，雙邊日誌依 X-Request-Id 成功配對率達 99.5% 以上 |
| 雙端回應採集 | 擷取主路徑（JSP）與鏡像路徑（Spring Boot）之完整請求/回應內文 | 雙邊 Kafka 主題皆完整記錄 status、headers 與未壓縮之 body（512 KiB 內） |
| 差異檢出與降噪 | Diff Engine 比對 JSON-to-JSON 與 JSP HTML-to-JSON 語意差異 | 能精準抓出刻意植入的業務欄位差異，且對時間戳/UUID 等雜訊達成 0 誤報 |
| 寫入安全護欄 | 確保 POST/PUT/DELETE 異動請求絕不觸發流量鏡像 | 發送 100 筆寫入請求，Spring Boot 收到之影子寫入次數必須嚴格為 0 |
| 異常與超時隔離 | 模擬新版 Spring Boot 回應緩慢（5 秒）或噴出 HTTP 500 | 舊 JSP 主請求仍維持 100% HTTP 200，且 P99 延遲劣化受控於設定超時上限內 |
| 日誌背壓保護 | 模擬 Kafka 離線或停機時，APISIX 的穩定性與記憶體表現 | 主系統服務不中斷，積壓達 max\_pending\_entries 上限時自動丟棄新日誌、不發生 OOM |

### **二、PoC 架構拓樸與關鍵版本避坑**

#### **1\. 零侵入「內部迴圈採集路由（Loopback Shadow Route）」設計**

由於 proxy-mirror 預設會直接丟棄鏡像上游的回應，在 PoC 階段為了**無須修改 Spring Boot 程式碼即可同時收集雙端回應**，可採用 APISIX 內部迴圈路由設計：

* **路徑 A（對外主路由）**：接收用戶端 GET /legacy/api/\* 請求，依序執行 request-id（優先級 11010，最先注入統一 X-Request-Id）、proxy-mirror（將請求鏡像轉發至 APISIX 自身的內部路由 \[http\://127.0.0.1:9080/\_shadow/\](http\://127.0.0.1:9080/\_shadow/)...），並將主系統（JSP）的回應透過 kafka-logger 推送至 shadow-diff-primary 主題。  
* **路徑 B（對內影子採集路由）**：僅監聽 /\_shadow/\* 並以 ip-restriction 鎖定只允許 127.0.0.1 存取；透過 proxy-rewrite 將路徑改寫為 Spring Boot 的 /api/v1/\*，轉發至新版服務後，再由該路由的 kafka-logger 將 Spring Boot 回應（攜帶同一個 X-Request-Id）推送至 shadow-diff-candidate 主題。  
* **路徑 C（獨立 Diff Engine）**：同時消費兩個 Kafka 主題，以 X-Request-Id 在滑動時間視窗內合流、進行 HTML/JSON 正規化與降噪，輸出結構化比對報告。

#### **2\. 兩項 PoC 必避的技術地雷**

* **Kafka 必須鎖定 3.9.x 版本，切勿使用 Kafka 4.x**：APISIX 的 kafka-logger 底層依賴 lua-resty-kafka，該函式庫僅實作舊版 MessageSet 協定（Produce API 版本 0–2），而 Apache Kafka 4.x 已依據 KIP-724 徹底移除 v0/v1 訊息格式支援，連線會直接觸發 UnsupportedVersionException。因此 PoC 請務必使用 **apache/kafka:3.9.2**（單節點 KRaft 模式，免部署 ZooKeeper），並在 kafka-logger 設定 api\_version: 2 讓 Broker 正確記錄訊息時間戳。  
* **避免同時啟用 include\_resp\_body 與覆寫型 log\_format**：官方文件明確指出，若在開啟 include\_req\_body 或 include\_resp\_body 的同時自訂 log\_format，外掛將**不會**在日誌中輸出請求體與回應體。PoC 應維持預設日誌結構（原本即包含 request.headers、request.body、response.status、response.body 與 latency），若需附加自訂標籤，請改用 **log\_format\_extra** 追加欄位。

### **三、PoC 專案結構與核心組態實作**

為加速環境建置，PoC 採用 **APISIX Standalone 模式**（透過本地 YAML 載入組態，無須額外架設 etcd），整體以單份 Docker Compose 啟動。  
apisix-shadow-poc/  
├── docker-compose.yml  
├── conf/  
│ ├── config.yaml \# APISIX 靜態設定（Standalone 模式與 mirror 超時）  
│ └── apisix.yaml \# 路由與外掛規則（結尾須含 \#END）  
├── mock-legacy-jsp/ \# 模擬舊版 JSP（回傳 HTML 與舊版 JSON）  
├── mock-springboot/ \# 模擬新版 Spring Boot（含延遲與差異注入開關）  
└── diff-engine/ \# Python/Java Kafka 雙主題比對程式

#### **1\. docker-compose.yml（APISIX Standalone \+ Kafka 3.9.2 KRaft）**

掛載 config.yaml 與 apisix.yaml 至 APISIX 容器，並以單節點 KRaft 模式啟動 Kafka 3.9.2（同時設定容器內通訊位址 kafka:9092 與本機除錯位址 localhost:19092）：

YAML  
services:  
  apisix:  
    image: apache/apisix:3.21.0-ubuntu  
    container\_name: poc-apisix  
    environment:  
      APISIX\_STAND\_ALONE: "true"  
    ports:  
      \- "9080:9080"  
    volumes:  
      \- ./conf/config.yaml:/usr/local/apisix/conf/config.yaml:ro  
      \- ./conf/apisix.yaml:/usr/local/apisix/conf/apisix.yaml:ro  
    depends\_on:  
      \- kafka  
      \- mock-legacy-jsp  
      \- mock-springboot  
    networks:  
      \- poc-net

  kafka:  
    image: apache/kafka:3.9.2  
    container\_name: poc-kafka  
    ports:  
      \- "19092:19092"  
    environment:  
      KAFKA\_NODE\_ID: 1  
      KAFKA\_PROCESS\_ROLES: "broker,controller"  
      CLUSTER\_ID: "4L6g3nShT-eMCtK--X86sw"  
      KAFKA\_LISTENERS: "CONTROLLER://:29093,PLAINTEXT://:9092,PLAINTEXT\_HOST://:19092"  
      KAFKA\_ADVERTISED\_LISTENERS: "PLAINTEXT://kafka:9092,PLAINTEXT\_HOST://localhost:19092"  
      KAFKA\_LISTENER\_SECURITY\_PROTOCOL\_MAP: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT\_HOST:PLAINTEXT"  
      KAFKA\_CONTROLLER\_QUORUM\_VOTERS: "1@kafka:29093"  
      KAFKA\_CONTROLLER\_LISTENER\_NAMES: "CONTROLLER"  
      KAFKA\_INTER\_BROKER\_LISTENER\_NAME: "PLAINTEXT"  
      KAFKA\_OFFSETS\_TOPIC\_REPLICATION\_FACTOR: 1  
      KAFKA\_AUTO\_CREATE\_TOPICS\_ENABLE: "true"  
    networks:  
      \- poc-net

  mock-legacy-jsp:  
    build: ./mock-legacy-jsp  
    container\_name: poc-legacy-jsp  
    networks:  
      \- poc-net

  mock-springboot:  
    build: ./mock-springboot  
    container\_name: poc-springboot  
    networks:  
      \- poc-net

  diff-engine:  
    build: ./diff-engine  
    container\_name: poc-diff-engine  
    environment:  
      KAFKA\_BOOTSTRAP\_SERVERS: "kafka:9092"  
      PRIMARY\_TOPIC: "shadow-diff-primary"  
      CANDIDATE\_TOPIC: "shadow-diff-candidate"  
    depends\_on:  
      \- kafka  
    networks:  
      \- poc-net

networks:  
  poc-net:  
    driver: bridge

#### **2\. conf/config.yaml（啟用 Standalone 並收緊 proxy-mirror 超時）**

設定 APISIX 僅作為資料平面從 YAML 讀取路由，並將 proxy-mirror 預設 60 秒超時收緊至毫秒/秒級以驗證隔離效果：

YAML  
deployment:  
  role: data\_plane  
  role\_data\_plane:  
    config\_provider: yaml

plugin\_attr:  
  proxy-mirror:  
    timeout:  
      connect: 500ms  
      read: 2000ms  
      send: 500ms

#### **3\. conf/apisix.yaml（三條路由驗證唯讀鏡像、寫入隔離與雙端採集）**

請注意三項細節：

> 1. 檔案結尾**必須包含 \#END**，APISIX 才會正確載入並支援熱重載。  
> 2. PoC 功能驗證階段將 kafka-logger 的 batch\_max\_size 設為 1，使日誌即時送出以便觀測（預設為每 5 秒或滿 1,000 筆才批次送出）；進行壓測時再改回批次設定。  
> 3. 兩條採集路由皆透過 proxy-rewrite 將 Accept-Encoding 設為 identity，避免上游回傳壓縮二進位內文干擾比對；且因 proxy-mirror 預設優先級（1010）高於 proxy-rewrite（1008），主路由顯式將 proxy-mirror 的 \_meta.priority 調降為 1000。

YAML  
upstreams:  
  \- id: legacy-jsp-upstream  
    type: roundrobin  
    nodes:  
      "mock-legacy-jsp:8080": 1  
  \- id: springboot-upstream  
    type: roundrobin  
    nodes:  
      "mock-springboot:8080": 1

routes:  
  \# 路由 1：唯讀查詢路由（開啟 request-id \+ proxy-mirror \+ kafka-logger）  
  \- id: order-query-primary  
    uri: /legacy/api/orders/\*  
    methods: \["GET"\]  
    upstream\_id: legacy-jsp-upstream  
    plugins:  
      request-id:  
        header\_name: "X-Request-Id"  
        include\_in\_response: true  
        algorithm: "uuid"  
      proxy-rewrite:  
        headers:  
          set:  
            Accept-Encoding: "identity"  
      proxy-mirror:  
        host: "http\://127.0.0.1:9080"  
        path: "/\_shadow"  
        path\_concat\_mode: "prefix"  
        sample\_ratio: 1  
        \_meta:  
          priority: 1000  
      kafka-logger:  
        brokers:  
          \- host: "kafka"  
            port: 9092  
        kafka\_topic: "shadow-diff-primary"  
        api\_version: 2  
        batch\_max\_size: 1  
        include\_req\_body: true  
        include\_resp\_body: true  
        max\_req\_body\_bytes: 524288  
        max\_resp\_body\_bytes: 524288  
        log\_format\_extra:  
          role: "primary"

  \# 路由 2：寫入異動路由（明確排除 proxy-mirror，防範重複寫入）  
  \- id: order-write-primary-only  
    uri: /legacy/api/orders/\*  
    methods: \["POST", "PUT", "DELETE"\]  
    upstream\_id: legacy-jsp-upstream  
    plugins:  
      request-id:  
        header\_name: "X-Request-Id"  
        include\_in\_response: true

  \# 路由 3：內部影子採集路由（僅允許本機鏡像子請求，改寫路徑後記錄 Spring Boot 回應）  
  \- id: order-query-shadow-collector  
    uri: /\_shadow/legacy/api/orders/\*  
    methods: \["GET"\]  
    upstream\_id: springboot-upstream  
    plugins:  
      ip-restriction:  
        whitelist:  
          \- "127.0.0.1"  
      proxy-rewrite:  
        regex\_uri: \["^/\_shadow/legacy/api/(.\*)", "/api/v1/\$1"\]  
        headers:  
          set:  
            Accept-Encoding: "identity"  
      kafka-logger:  
        brokers:  
          \- host: "kafka"  
            port: 9092  
        kafka\_topic: "shadow-diff-candidate"  
        api\_version: 2  
        batch\_max\_size: 1  
        include\_req\_body: true  
        include\_resp\_body: true  
        max\_req\_body\_bytes: 524288  
        max\_resp\_body\_bytes: 524288  
        log\_format\_extra:  
          role: "candidate"  
\#END

### **四、獨立 Diff Engine 設計重點**

PoC 階段建議以 Python（confluent-kafka \+ deepdiff \+ beautifulsoup4）或 Spring Boot（spring-kafka \+ json-unit \+ jsoup）撰寫輕量級比對服務，實作四個核心模組：

> 1. **雙主題消費與滑動視窗關聯（Join Window）**：  
   * 同時訂閱 shadow-diff-primary 與 shadow-diff-candidate，抽取日誌中的 request.headers\["x-request-id"\] 作為關聯鍵（Key）。  
   * 將先抵達的訊息暫存於記憶體 TTL Map（或 Redis，PoC 建議設定 15 秒過期）；當兩邊皆抵達即觸發比對並移除暫存；若超過 15 秒仍缺席，則記錄為 SHADOW\_MISSING\_OR\_TIMEOUT 指標。  
> 2. **異質格式正規化轉接器（Normalizer）**：  
   * **JSON vs. JSON 端點**：直接解析 response.body，套用白名單規則剔除或遮罩非確定性欄位（如 serverTime、traceId、generatedAt）。  
   * **JSP HTML vs. Spring Boot JSON 端點**：於正規化層依 URI 路由對應 HTML 解析規則（CSS Selector 抽取舊 JSP 頁面的訂單編號、金額、狀態文字），轉換為與新版 API 一致的標準化 JSON 結構後再比對。  
> 3. **差異分級判定**：  
   * EXACT\_MATCH：狀態碼與核心業務欄位完全一致。  
   * NOISE\_ONLY\_DIFF：僅在忽略欄位或數值型態格式（如 "100.00" vs 100）存在可接受差異。  
   * BUSINESS\_MISMATCH：狀態碼不同或核心業務欄位值不符，立即將 X-Request-Id、請求 URI、雙方差異欄位路徑與耗時差（candidate.latency \- primary.latency）寫入 JSONL 報告或印出告警。

### **五、兩週執行時程與 6 大測試劇本**

#### **執行時程建議（10 個工作天）**

#### **階段 時程 核心 交付物**

#### **Phase 1：基礎環境建置Day 1–2**

#### **完成 Docker Compose 編排，啟動 APISIX Standalone、Kafka 3.9.2 KRaft 與新舊 Mock 服務；驗證 Kafka 主題可透過 /opt/kafka/bin/kafka-console-consumer.sh 消費訊息**

#### **Phase 2：鏡像與雙端採集驗證Day 3–4**

#### **套用 apisix.yaml 與 config.yaml，確認 GET 請求同時觸發兩條主題且 X-Request-Id 一致、POST 寫入不觸發鏡像**

#### **Phase 3：Diff Engine 開發Day 5–6**

#### **實作雙主題合流、JSON 降噪比對與 1 支 JSP HTML-to-JSON 語意比對範例，產出差異統計報告**

#### **Phase 4：故障隔離與效能壓測Day 7–8**

#### **執行超時注入、HTTP 500 注入、Kafka 停機背壓測試，並使用 wrk/k6 壓測鏡像對主系統之延遲與記憶體開銷**

#### **Phase 5：結果覆盤與決策Day 9–10**

#### **彙整壓測數據、記憶體增長曲線與差異報告，確認正式環境部署架構（Go/No-Go 會議）**

#### **6 大必測劇本與驗證指令**

> 1. **劇本 1（基本等價驗證）**：發送 curl \-i \[http\://127.0.0.1:9080/legacy/api/orders/1001\](http\://127.0.0.1:9080/legacy/api/orders/1001)，檢查回應標頭帶有 X-Request-Id，並驗證 Diff Engine 輸出 EXACT\_MATCH。  
> 2. **劇本 2（差異精準檢出）**：調整 mock-springboot 回傳略微不同的金額（例如稅額四捨五入差異 1 元）或缺少欄位，重新發送查詢，確認 Diff Engine 準確回報 BUSINESS\_MISMATCH 與精確欄位路徑。  
> 3. **劇本 3（JSP HTML 與 JSON 語意比對）**：新增一條模擬舊版 GET /legacy/order/detail.jsp?id=1001 回傳 HTML 表格、新版回傳 JSON 的路由，驗證 Diff Engine 的 DOM 抽取器能正確完成語意比對並忽略動態時間戳雜訊。  
> 4. **劇本 4（寫入安全護欄）**：發送 curl \-X POST \[http\://127.0.0.1:9080/legacy/api/orders/1001\](http\://127.0.0.1:9080/legacy/api/orders/1001) \-d '{"qty":1}'，檢查 mock-springboot 存取日誌確認**零請求進入**，shadow-diff-candidate 主題無新增訊息。  
> 5. **劇本 5（新系統慢回應與故障隔離）**：令 mock-springboot 故意延遲 5 秒（高於 config.yaml 中 read: 2000ms）或回傳 HTTP 500，驗證用戶端請求仍取得舊 JSP 的 HTTP 200；觀測主請求延遲是否受鏡像子請求影響，以及 Diff Engine 是否正確記錄 SHADOW\_MISSING\_OR\_TIMEOUT 或狀態碼差異。  
> 6. **劇本 6（取樣、截斷與 Kafka 斷線背壓）**：  
   * 將 sample\_ratio 改為 0.2 並發送 500 筆請求，確認鏡像命中率約為 20%。  
   * 執行 docker stop poc-kafka 並以 k6 持續施壓 2 分鐘，驗證 APISIX 主路由依然正常回傳 JSP 結果，且監控 APISIX 容器記憶體受 max\_pending\_entries（預設 8,192 筆）保護而未失控。

### **六、PoC 驗證通過後，邁向正式環境的必要調校**

若 PoC 達成全部驗收門檻，準備導入測試環境（UAT）或正式環境時，需針對下列四點進行正式化調整：

* **恢復批次推送並依回應體積評估記憶體**：將 kafka-logger 的 batch\_max\_size 從 PoC 的 1 調回預設 1000（或依流量調整為 200–500），搭配 inactive\_timeout: 5 與 buffer\_duration: 60 降低對 Kafka 的頻繁請求。同時留意官方實測數據：在預設 max\_pending\_entries: 8192 下，若同時記錄請求體與回應體，每筆 1 KB \+ 1 KB 在日誌伺服器無回應時約佔用單一 Worker 約 100 MB 記憶體，若擴大至 16 KB \+ 16 KB 則會飆升至約 840 MB；因此若業務 JSON 偏大，務必調降 max\_pending\_entries 與 max\_resp\_body\_bytes。  
* **評估消除「內部迴圈」雙跳開銷**：PoC 使用內部迴圈路由是為了免改 Spring Boot 程式碼；正式環境在高併發下若欲節省 APISIX 兩次進出連線資源，可改由新版 Spring Boot 掛載非同步 HTTP Filter 直接寫入 shadow-diff-candidate，或由獨立的次級 APISIX 專責承接影子流量。  
* **從單節點轉為高可用部署**：正式環境將 Kafka 升級為至少 3 節點 KRaft 叢集（設定 3 個 Controller Quorum 與適當的 Replication Factor），APISIX 則視維運習慣轉為 Decoupled 模式（etcd 控制面/資料面分離）或透過 GitOps 控管 Standalone apisix.yaml 發布。  
* **落實唯讀與副作用隔離**：確保 Spring Boot 影子實例連接資料庫唯讀副本（僅具 SELECT 權限），並將寄信、簡訊、金流與外部 Webhook 全面切換為 Mock 實作。