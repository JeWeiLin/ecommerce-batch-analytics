# E-commerce Batch Analytics Platform

使用 **PySpark + Delta Lake + Apache Airflow** 建立的電商批次分析平台：可排程、可重跑、可回補，並在每一層記錄資料品質與執行指標。
分析層以 **Trino** 直接查詢 Delta 表，並透過 **Apache Superset** 呈現儀表板。

> **核心問題**：如何每天將訂單、訂單明細、客戶、商品資料轉換成「可信賴」的分析資料，
> 同時保留客戶與商品屬性的歷史變化，讓分析人員能正確查詢營收、商品表現與客戶回購行為？

---

## 目錄

1. [設計目標](#1-設計目標)
2. [技術棧](#2-技術棧)
3. [系統架構](#3-系統架構)
4. [資料流程與分層設計](#4-資料流程與分層設計)
5. [Airflow DAG](#5-airflow-dag)
6. [核心機制](#6-核心機制)
7. [資料模型](#7-資料模型)
8. [資料品質與可觀測性](#8-資料品質與可觀測性)
9. [快速開始](#9-快速開始)
10. [分析層：Trino + Superset](#10-分析層trino--superset)
11. [設定參數](#11-設定參數)
12. [測試](#12-測試)
13. [目錄結構](#13-目錄結構)
14. [已知限制與後續規劃](#14-已知限制與後續規劃)
15. [延伸文件](#15-延伸文件)

---

## 1. 設計目標

| 目標 | 具體要求 | 實作摘要 |
|---|---|---|
| **冪等性（Idempotency）** | 同一天重跑任意次、或在處理較新日期後回補舊日期，Gold 結果必須完全相同 | `replaceWhere` 覆寫分區、`MERGE` upsert、row hash 比對、決定性 surrogate key |
| **增量處理（Incremental）** | 每批只處理當日資料，且只重算受影響的 Gold 範圍 | 只讀當日 Bronze 分區；Gold 只重建本批次被新增/更新的訂單，並只重算受影響的日期與客戶 |
| **歷史追蹤（SCD Type 2）** | 依「下單當時」的客戶分群與商品成本計算指標 | 通用 SCD2/SCD1 引擎 + fact 以 `order_ts` 做 point-in-time join |
| **資料品質（Data Quality）** | 壞資料不能污染下游，且必須可追溯原因 | 規則化驗證 → quarantine（含原因）→ 無效比例門檻 → 輸出驗證 23 項 |
| **可觀測性（Observability）** | 每次執行都能回答「處理了多少、丟掉多少、花多久、為何失敗」 | `ops.pipeline_metrics`、`ops.dq_results`、來源檔 manifest（筆數 + MD5） |

---

## 2. 技術棧

| 類別 | 技術 | 版本 | 用途 |
|---|---|---|---|
| 運算引擎 | Apache Spark (PySpark) | 3.5.4 | 批次轉換，local mode 執行於 Airflow 容器內 |
| 儲存格式 | Delta Lake (`delta-spark`) | 3.2.1 | ACID、`MERGE`、`replaceWhere`、time travel |
| 排程協調 | Apache Airflow | 2.10.5（LocalExecutor） | DAG 排程、重試、回補 |
| 中繼資料庫 | PostgreSQL | 16 | Airflow metadata DB |
| 查詢引擎 | Trino | 483 | 以 Delta connector 直接讀取 Gold / Ops 表 |
| BI | Apache Superset | 6.1.0 | 儀表板與 SQL Lab |
| 物件儲存（選用） | MinIO | 2024-12 | S3 相容儲存（`s3a://`） |
| 執行環境 | Docker Compose、Python 3.11、Java 17 | — | 全部服務容器化 |
| 測試 | pytest | 8.3.4 | 單元測試、端到端測試、DAG 完整性測試 |

---

## 3. 系統架構

![系統架構圖](docs/architecture.svg)

<details>
<summary>文字版架構（Mermaid）</summary>

```mermaid
flowchart LR
    subgraph SRC["Landing（每日增量 CSV）"]
        direction TB
        L1["orders.csv"]
        L2["order_items.csv"]
        L3["customers.csv"]
        L4["products.csv"]
    end

    subgraph ORCH["Apache Airflow（@daily）"]
        DAG["ecommerce_daily_batch<br/>5 個可獨立重試的 task"]
    end

    subgraph LAKE["Delta Lake（data/lake 或 s3a://）"]
        direction LR
        BR["Bronze<br/>原始字串 + 血緣欄位"]
        SV["Silver<br/>型別化 / 標準化 / 驗證 / 去重"]
        QR["Quarantine<br/>無效資料 + _dq_reason"]
        GD["Gold<br/>dim_customer · dim_product（SCD2）<br/>fact_sales<br/>agg_daily_sales · agg_customer_orders"]
        OPS["Ops<br/>pipeline_metrics · dq_results · manifests"]
        BR --> SV
        BR -. 無效資料 .-> QR
        SV --> GD
    end

    subgraph ANA["分析層（make analytics）"]
        TR["Trino<br/>Delta connector（唯讀）"]
        SS["Superset<br/>儀表板 / SQL Lab"]
        TR --> SS
    end

    SRC --> BR
    DAG -- "python -m ecommerce.jobs.&lt;job&gt;" --> LAKE
    DAG -. 執行指標 / 驗證結果 .-> OPS
    GD --> TR
    OPS --> TR
```

</details>

**職責分離**：Airflow 只負責排程、重試與相依性；實際資料處理由各 task 啟動的 PySpark job 完成。
每個 job 皆可脫離 Airflow 以 CLI 單獨執行，參數完全相同（`--batch-date`、`--run-id`、`--tables`）。

### 容器拓樸

```mermaid
flowchart TB
    subgraph CORE["預設服務（make up）"]
        PG[("postgres<br/>Airflow metadata")]
        INIT["airflow-init<br/>db migrate + 建立帳號（執行完即結束）"]
        WEB["airflow-webserver<br/>:8080"]
        SCH["airflow-scheduler<br/>執行 task 與 Spark job"]
        INIT --> PG
        WEB --> PG
        SCH --> PG
    end

    subgraph ANALYTICS["profile: analytics（make analytics）"]
        TRINO["trino<br/>:8081"]
        SINIT["superset-init"]
        SUP["superset<br/>:8088"]
        SINIT --> SUP
        SUP --> TRINO
    end

    subgraph S3["profile: minio（選用）"]
        MINIO[("minio<br/>:9000 / console :9001")]
    end

    DISK[("./data<br/>landing / lake / trino-metastore")]
    SCH <-->|讀寫| DISK
    TRINO -->|唯讀掛載 data/lake| DISK
    SCH -.->|"ECOM_LAKE_ROOT=s3a://..."| MINIO
```

---

## 4. 資料流程與分層設計

### 4.1 來源資料（Landing）

路徑：`data/landing/<YYYY-MM-DD>/<table>.csv`，由 `ecommerce.datagen` 產生合成資料（含刻意注入的髒資料、訂單狀態變更、客戶/商品屬性變更）。

| 檔案 | 欄位 | 主鍵 | 每日內容 |
|---|---|---|---|
| `orders.csv` | order_id, customer_id, order_ts, status, updated_at | order_id | 新訂單 + 舊訂單狀態變更 |
| `order_items.csv` | order_id, product_id, quantity, unit_price, discount_amount | (order_id, product_id) | 新訂單的明細 |
| `customers.csv` | customer_id, customer_name, email, city, segment, updated_at | customer_id | 新客戶 + 屬性變更 |
| `products.csv` | product_id, product_name, category, unit_cost, list_price, updated_at | product_id | 新商品 + 價格/成本變更 |

### 4.2 分層與寫入策略

| 層 | 路徑 | 內容 | 寫入方式 | 冪等機制 |
|---|---|---|---|---|
| Bronze | `lake/bronze/<table>` | 原始字串 + `_batch_date, _batch_id, _run_id, _source_file, _ingestion_ts, _row_hash` | 依 `_batch_date` 分區覆寫 | `replaceWhere _batch_date = ds` |
| Quarantine | `lake/quarantine/<table>` | 無效資料原始值 + `_dq_reason` | 依 `_batch_date` 分區覆寫 | `replaceWhere _batch_date = ds` |
| Silver `products` / `customers` | `lake/silver/...` | 清洗後的變更紀錄（SCD2 的輸入） | 依 `_batch_date` 分區覆寫 | `replaceWhere _batch_date = ds` |
| Silver `orders` | `lake/silver/orders` | 訂單目前狀態 | `MERGE` on `order_id` | 僅接受 `updated_at` 較新（或相同）的版本 |
| Silver `order_items` | `lake/silver/order_items` | 訂單明細 | `MERGE` on `(order_id, product_id)` | MERGE |
| Gold `dim_*` | `lake/gold/dim_customer`、`dim_product` | SCD2 + SCD1 維度 | staged `MERGE` | row hash 比對、舊變更不回寫、決定性 surrogate key |
| Gold `fact_sales` | `lake/gold/fact_sales` | 訂單明細粒度事實表 | `MERGE` on `(order_id, product_id)` | 只處理本批次受影響訂單 |
| Gold `agg_daily_sales` | `lake/gold/agg_daily_sales` | 日期 × 類別聚合 | 只重算受影響日期 | `replaceWhere order_date IN (...)` |
| Gold `agg_customer_orders` | `lake/gold/agg_customer_orders` | 客戶回購指標 | 只重算受影響客戶 | `MERGE` on `customer_id` |
| Ops | `lake/ops/...` | 執行指標、驗證結果、來源 manifest | append | 以 `run_id` 區分每次執行 |

---

## 5. Airflow DAG

DAG ID：`ecommerce_daily_batch`（[dags/ecommerce_daily_pipeline.py](dags/ecommerce_daily_pipeline.py)）

```mermaid
flowchart LR
    A["check_source_files<br/>PythonOperator<br/>retries=6 · 每 10 分鐘"]
    B["ingest_bronze<br/>BashOperator<br/>retries=2"]
    C["transform_silver<br/>BashOperator<br/>retries=0"]
    D["build_gold<br/>BashOperator<br/>retries=2 · depends_on_past"]
    E["validate_outputs<br/>BashOperator<br/>retries=0"]
    A --> B --> C --> D --> E
```

| 設定 | 值 | 理由 |
|---|---|---|
| `schedule` | `@daily` | 每日批次 |
| `start_date` | 2024-01-01（UTC） | 與合成資料起始日一致 |
| `catchup` | `False` | 歷史日期一律以 `airflow dags backfill` 明確處理 |
| `max_active_runs` | `1` | 避免多天平行執行導致 SCD2 版本錯亂 |
| `build_gold.depends_on_past` | `True` | 前一天 Gold 成功才處理今天，確保維度依時間順序建立 |
| 預設重試 | 2 次，指數退避（5 → 最多 30 分鐘） | 處理暫時性錯誤 |
| `check_source_files` 重試 | 6 次、固定間隔 10 分鐘 | 容忍來源檔案晚到約 1 小時 |
| `transform_silver` / `validate_outputs` 重試 | 0 | 資料品質問題不會因重試而自行修復，應快速失敗 |
| `execution_timeout` | 1 小時 | 防止 task 卡住 |
| 新建 DAG 預設狀態 | 暫停 | 由使用者以 `make unpause` 明確開啟 |

**處理日期**：所有 task 以 Airflow logical date `{{ ds }}` 決定處理哪一天，不依賴系統時間。
因此排程執行、手動重跑、回補歷史日期，處理的都是同一份資料，結果一致。

**部分重跑**：以 *Trigger DAG w/ config* 傳入參數，只重跑指定的表（留空代表全部；表的執行順序固定依相依關係）：

```json
{"silver_tables": "orders,order_items", "gold_tables": "fact_sales,agg_daily_sales"}
```

---

## 6. 核心機制

### 6.1 冪等性與回補安全

| 層 | 為什麼重跑不會重複或錯亂 |
|---|---|
| Bronze / Quarantine / Silver 變更紀錄 | `replaceWhere _batch_date = ds` 只替換當天分區 |
| Silver `orders` | MERGE 條件 `s.updated_at > t.updated_at OR (相同 updated_at 且 s._batch_date >= t._batch_date)`：回補舊日期不會把訂單狀態倒退 |
| Gold 維度 | row hash 未變 → 不產生新版本；`effective_from` 早於目前版本的變更 → 忽略；surrogate key = `xxhash64(key, effective_from)`，重建時 key 相同 |
| Gold `fact_sales` / `agg_customer_orders` | 以自然鍵 MERGE |
| Gold `agg_daily_sales` | 受影響日期整段 `replaceWhere` 重算 |
| Ops | append，但每筆都帶 `run_id`，可區分各次執行 |

驗證：`test_reruns_are_idempotent_and_backfill_safe`——跑 3 天 → 重跑第 3 天 → 回補第 2 天，比對 Gold 各表內容完全一致。

### 6.2 增量處理

```mermaid
flowchart TB
    S1["Silver orders<br/>_batch_date = ds 的訂單"] --> AFF
    S2["Silver order_items<br/>_batch_date = ds 的明細"] --> AFF
    AFF["受影響訂單集合<br/>（新訂單 ∪ 狀態變更的舊訂單）"]
    AFF --> F["重建這些訂單的 fact 列<br/>MERGE 進 fact_sales"]
    F --> DT["找出這些 fact 列的 order_date"]
    F --> CU["找出這些 fact 列的 customer_id"]
    DT --> AG1["agg_daily_sales<br/>replaceWhere order_date IN (...)"]
    CU --> AG2["agg_customer_orders<br/>MERGE on customer_id"]
```

例：1 月 2 日的訂單在 1 月 4 日轉為 `refunded`，1 月 4 日的批次會重建該訂單的 fact 列，並**重算 1 月 2 日**的每日聚合，營收被正確沖回，不需要全量重建。

### 6.3 SCD Type 2 與 point-in-time join

| 維度 | SCD2 欄位（保留歷史） | SCD1 欄位（直接覆寫） |
|---|---|---|
| `dim_customer` | city, segment | customer_name, email |
| `dim_product` | category, unit_cost, list_price | product_name |

```mermaid
flowchart TB
    IN["當日 Silver 變更紀錄"] --> P["每個 key 只保留當日最後一筆變更<br/>計算 SCD2 欄位的 row_hash"]
    P --> J{"與目前版本比對"}
    J -->|key 不存在| NEW["插入為新的目前版本"]
    J -->|hash 相同| SAME["SCD2 不變<br/>僅覆寫 SCD1 欄位"]
    J -->|hash 不同且 effective_from 較新| CHG["關閉舊版本（effective_to = 新 effective_from）<br/>插入新版本（is_current = true）"]
    J -->|effective_from 較舊| OLD["忽略（回補不會讓維度倒退）"]
```

- 版本區間為左閉右開 `[effective_from, effective_to)`；目前版本 `effective_to = 9999-12-31 00:00:00`。
- `fact_sales` 以 `order_ts` 對維度做 point-in-time join，取得**下單當下**的 `category`、`unit_cost`、`customer_segment`、`customer_city`。
- 若找不到涵蓋該時間點的版本（維度晚到），退回目前版本；完全找不到時 surrogate key 為 `-1`（並由驗證項目監控比例）。
- 粒度為日批次：同一批次內同一 key 的多次變更只保留最後一次。

### 6.4 訂單狀態與營收認列

```mermaid
stateDiagram-v2
    [*] --> placed
    placed --> paid
    placed --> cancelled
    paid --> shipped
    shipped --> delivered
    delivered --> refunded
    cancelled --> [*]
    refunded --> [*]

    note right of paid
        paid / shipped / delivered
        認列營收
    end note
    note right of refunded
        placed / cancelled / refunded
        營收為 0；refunded 計入 refunded_amount
    end note
```

| 指標 | 定義 |
|---|---|
| `gross_amount` | quantity × unit_price |
| `net_amount` | gross_amount − discount_amount |
| `recognized_revenue` | 狀態屬於 `paid`/`shipped`/`delivered` 時為 net_amount，否則為 0 |
| `cost_amount` | quantity × unit_cost（**下單時點**成本，來自 dim_product SCD2） |
| `gross_profit` | 認列狀態時為 recognized_revenue − cost_amount，否則為 0 |
| `refunded_amount` | status = `refunded` 時的 net_amount |
| `avg_order_value`（agg） | net_revenue / order_count，為「類別歸屬 AOV」；全站 AOV 請由 fact_sales 計算 |
| `is_repeat_customer` | 認列訂單數 ≥ 2 |

完整口徑見 [docs/data_model.md](docs/data_model.md)。

---

## 7. 資料模型

Gold 層為星狀模型（star schema），事實表粒度為「一筆訂單明細」（order_id × product_id）。

```mermaid
erDiagram
    dim_customer ||--o{ fact_sales : "customer_sk（下單時點版本）"
    dim_product  ||--o{ fact_sales : "product_sk（下單時點版本）"
    fact_sales }|..|| agg_daily_sales : "彙總至 order_date × category"
    fact_sales }|..|| agg_customer_orders : "彙總至 customer_id"

    dim_customer {
        bigint customer_sk PK "xxhash64(customer_id, effective_from)"
        string customer_id "自然鍵"
        string city "SCD2"
        string segment "SCD2"
        string customer_name "SCD1"
        string email "SCD1"
        timestamp effective_from
        timestamp effective_to
        boolean is_current
        string row_hash
    }

    dim_product {
        bigint product_sk PK "xxhash64(product_id, effective_from)"
        string product_id "自然鍵"
        string category "SCD2"
        decimal unit_cost "SCD2"
        decimal list_price "SCD2"
        string product_name "SCD1"
        timestamp effective_from
        timestamp effective_to
        boolean is_current
        string row_hash
    }

    fact_sales {
        string order_id PK
        string product_id PK
        string customer_id
        bigint customer_sk FK
        bigint product_sk FK
        timestamp order_ts
        date order_date
        string order_status
        string category "下單時點"
        string customer_segment "下單時點"
        string customer_city "下單時點"
        int quantity
        decimal unit_price
        decimal unit_cost "下單時點"
        decimal gross_amount
        decimal discount_amount
        decimal net_amount
        boolean is_revenue
        decimal recognized_revenue
        decimal cost_amount
        decimal gross_profit
        decimal refunded_amount
    }

    agg_daily_sales {
        date order_date PK
        string category PK
        bigint order_count
        bigint units_sold
        decimal gross_revenue
        decimal discount_amount
        decimal net_revenue
        decimal cost_amount
        decimal gross_profit
        bigint cancelled_order_count
        decimal refunded_amount
        decimal avg_order_value
        double gross_margin_pct
    }

    agg_customer_orders {
        string customer_id PK
        date first_order_date
        date second_order_date
        date last_order_date
        bigint order_count
        decimal lifetime_revenue
        boolean is_repeat_customer
        int days_to_second_order
    }
```

> 金額欄位：Silver 為 `DECIMAL(12,2)`、fact 為 `DECIMAL(14,2)`、聚合為 `DECIMAL(18,2)`。
> 各表另含技術欄位 `_batch_date`、`_updated_ts`（圖中省略）。

---

## 8. 資料品質與可觀測性

### 8.1 Silver 驗證流程

```mermaid
flowchart TB
    B["Bronze 當日分區"] --> T["型別化與標準化<br/>trim、空字串轉 NULL、City Title Case、<br/>segment 轉 snake_case、email 小寫"]
    T --> R{"套用驗證規則"}
    R -->|違反任一規則| Q["Quarantine<br/>_dq_reason 以分號串接多個原因"]
    R -->|通過| D["依主鍵去重<br/>保留 updated_at 最新者<br/>（再依 _ingestion_ts、_row_hash 決定順序）"]
    Q --> G{"無效比例 ≤ 門檻？"}
    D --> G
    G -->|否| FAIL["批次失敗<br/>Silver 不更新，quarantine 保留供排查"]
    G -->|是| W["寫入 Silver"]
```

| 表 | 主要規則 |
|---|---|
| orders | 必填（order_id、customer_id）、時間格式、時間不得晚於批次日結束、狀態合法、`updated_at ≥ order_ts` |
| order_items | 數量為正整數、單價 ≥ 0、折扣合法且不超過毛額、參照完整性（訂單與商品必須存在） |
| customers | 必填（customer_id、city）、segment 合法、email 格式、時間格式 |
| products | 必填（product_id、category）、成本 ≥ 0、售價 > 0、時間格式 |

**品質門檻**（各表無效比例上限）：orders / order_items **5%**、customers / products **10%**，可用 `ECOM_DQ_MAX_INVALID_RATIO` 統一覆寫。
重複資料不視為無效，筆數記錄於 `duplicate_rows`。

### 8.2 輸出驗證（validate_outputs，共 23 項）

| 類別 | 檢查 | 項數 | 嚴重度 |
|---|---|---|---|
| 主鍵唯一 | fact_sales、agg_daily_sales | 2 | error |
| SCD2 完整性 | 每個 key 恰好一個目前版本、每個 key 都有目前版本、區間有效、版本連續（× 2 個維度） | 8 | error |
| 金額正確性 | fact 認列營收總和 = agg net_revenue 總和（容差 0.01）；無負營收 / 非正數量；非認列狀態營收為 0 | 3 | error |
| 筆數對帳 | Bronze = Silver 有效 + 隔離 + 重複；quarantine 筆數 = metrics 記錄（× 4 張表） | 8 | error |
| 批次健康度 | 批次至少有 1 筆訂單；未知維度比例 ≤ 1% | 2 | warn |

所有結果寫入 `ops.dq_results`；任一 `error` 級檢查失敗即讓 task（與該次 DAG run）失敗。

### 8.3 執行指標

| Ops 資料 | 粒度 | 內容 |
|---|---|---|
| `ops.pipeline_metrics` | run × task × table | status、input / output / invalid / duplicate rows、duration_seconds、錯誤訊息、details（JSON，如各無效原因筆數、受影響日期） |
| `ops.dq_results` | run × check | check_name、table_name、severity、passed、observed、expected |
| `ops/manifests/<ds>.json` | 每批次 | 每個來源檔的路徑、筆數、MD5、多餘欄位 |

即使 task 失敗，指標也會寫入（`status = failed` 並附錯誤訊息），且寫入指標本身失敗不會掩蓋原始錯誤。

---

## 9. 快速開始

### 9.1 前置需求

- **Docker Desktop**（含 Docker Compose v2），建議分配至少 **6 GB** 記憶體（Spark 與 Airflow 同時執行）
- `make`
- 可用的連接埠：`8080`（Airflow）、`8081`（Trino）、`8088`（Superset）；選用 `9000/9001`（MinIO）

本機**不需要**安裝 Python、Java 或 Spark；所有程式皆在容器內執行。

> 第一次使用？建議照著 [docs/walkthrough.md](docs/walkthrough.md) 一步一步操作，每一步都有預期輸出說明。

### 9.2 執行 pipeline

```bash
make up                                       # 1. 建置映像並啟動 Airflow（首次約 5–10 分鐘）
                                              #    http://localhost:8080，帳密 airflow / airflow
make data DAYS=7                              # 2. 產生 2024-01-01 ~ 2024-01-07 的 landing CSV
make backfill START=2024-01-01 END=2024-01-07 # 3. 由 Airflow 依序處理 7 天，可在 Grid 頁面觀察
make inspect                                  # 4. 查看各層筆數、每日營收、SCD2 歷史、隔離原因、metrics
make rerun DATE=2024-01-03                    # 5. 重跑某一天 → 結果不變（冪等）
make test                                     # 6. 全部測試（約 6 分鐘；make test-fast 約 1 分鐘）
```

映像以 `apache/airflow:2.10.5-python3.11` 為基礎，另外安裝 Java 17、PySpark 與 Delta Lake，並在建置階段預先下載 Delta jar（見 [docker/airflow/Dockerfile](docker/airflow/Dockerfile)）。
專案的 `dags/`、`src/`、`scripts/`、`tests/`、`data/`、`logs/` 皆掛載進容器，修改程式後不需重建映像；容器產生的資料位於本機 `data/`。

### 9.3 Make 指令一覽

| 指令 | 用途 |
|---|---|
| `make up` | 建置映像並啟動 Airflow |
| `make data DAYS=n START=yyyy-mm-dd` | 產生 n 天合成資料（會先清空 landing） |
| `make backfill START=... END=...` | 透過 Airflow 處理指定日期區間（已處理過的日期會重跑） |
| `make rerun DATE=...` | 重跑單一天 |
| `make unpause` | 開啟每日自動排程（DAG 預設暫停） |
| `make inspect` | 列印各層資料摘要 |
| `make test` / `make test-fast` | 全部測試 / 排除端到端測試 |
| `make logs` | 追蹤 scheduler 日誌 |
| `make shell` | 進入 scheduler 容器 |
| `make clean` | 刪除處理後的資料（`data/lake`、Trino 註冊資訊），保留 landing CSV |
| `make analytics` / `make analytics-refresh` / `make analytics-down` | 啟動 / 更新 / 停止分析層（見第 10 節） |
| `make down` | 停止所有容器（保留執行紀錄） |
| `make reset` | 停止所有容器並刪除 Airflow / Superset 歷史（Docker volumes） |

### 9.4 單獨執行 job

與 Airflow task 執行的指令相同：

```bash
docker compose exec airflow-scheduler \
  python -m ecommerce.jobs.transform_silver --batch-date 2024-01-03 --tables orders,order_items
```

| Job | `--tables` 可選值 |
|---|---|
| `check_source_files` | —（不使用 Spark） |
| `ingest_bronze` | — |
| `transform_silver` | products, customers, orders, order_items |
| `build_gold` | dim_product, dim_customer, fact_sales, agg_daily_sales, agg_customer_orders |
| `validate_outputs` | — |
| `run_pipeline` | 依序執行上述 5 個步驟（端到端測試使用） |

---

## 10. 分析層：Trino + Superset

![Superset 儀表板](docs/superset_dashboard.png)

Gold 表建立後（例如已執行 `make backfill`），一個指令啟動分析層並建立儀表板：

```bash
make analytics
```

| 服務 | 網址 | 帳密 |
|---|---|---|
| Superset 儀表板 | http://localhost:8088/superset/dashboard/ecommerce-sales/ | admin / admin |
| Trino | http://localhost:8081 | 任意使用者名稱，無密碼 |

```mermaid
flowchart LR
    A["make analytics"] --> B["啟動 Trino + Superset<br/>（docker compose --profile analytics）"]
    B --> C["register_tables.sh<br/>註冊 Gold 5 張 + Ops 2 張表<br/>（已註冊或尚未建立者略過）"]
    C --> D["provision_dashboard.py<br/>REST API 建立連線、資料集、<br/>9 張圖表與儀表板"]
```

Trino 以**唯讀**方式掛載本機 `data/lake`，直接讀取 Delta 表，不需搬移資料。

| 圖表 | 資料來源 | 回答的問題 |
|---|---|---|
| Net revenue / Paid orders / Average order value | agg_daily_sales、fact_sales | 營收、訂單數、平均訂單金額 |
| Repeat customer rate | agg_customer_orders | 有多少買家回購 |
| Daily revenue & gross profit | agg_daily_sales | 每日營收與毛利趨勢 |
| Revenue by customer segment (at order time) | fact_sales | 依「下單當時」的客戶分群（SCD2）看營收 |
| Revenue & profit by category | agg_daily_sales | 哪個類別貢獻最多 |
| Top 10 products | fact_sales + dim_product | 熱銷商品 |
| Quarantined rows per batch | ops.pipeline_metrics | 每天被隔離的壞資料筆數 |

- 處理新日期後執行 `make analytics-refresh`：註冊新表並重建儀表板（圖表定義寫在程式中，重跑不會產生重複）。
- 也可在 Superset **SQL Lab** 直接查詢；[analytics/sql/](analytics/sql/) 提供現成的分析 SQL：

| 檔案 | 內容 |
|---|---|
| `00_register_tables.sql` | 手動註冊表（與 `register_tables.sh` 相同） |
| `01_daily_revenue.sql` | 每日營收、全站 AOV |
| `02_category_performance.sql` | 類別營收與毛利 |
| `03_repurchase.sql` | 回購率與回購間隔 |
| `04_scd2_history.sql` | 維度歷史版本查詢 |
| `05_data_quality.sql` | 隔離筆數、驗證結果 |

---

## 11. 設定參數

所有路徑皆由兩個根目錄組成，同一份程式可在本機、Airflow 容器或 MinIO 上執行（[src/ecommerce/config.py](src/ecommerce/config.py)）。

| 環境變數 | 預設值（容器內） | 說明 |
|---|---|---|
| `ECOM_LANDING_ROOT` | `/opt/airflow/data/landing` | 來源 CSV 根目錄 |
| `ECOM_LAKE_ROOT` | `/opt/airflow/data/lake` | Delta Lake 根目錄，可設為 `s3a://lakehouse/lake` |
| `ECOM_S3_ENDPOINT` | （空） | S3 相容端點，例如 `http://minio:9000` |
| `ECOM_DQ_MAX_INVALID_RATIO` | （各表預設值） | 統一覆寫所有表的無效比例門檻 |
| `ECOM_DQ_MIN_BATCH_ORDERS` | `1` | 批次最少訂單數（warn 級檢查） |
| `ECOM_LOG_LEVEL` | `INFO` | job 日誌層級 |
| `SPARK_DRIVER_MEMORY` | `2g` | Spark driver 記憶體 |
| `SUPERSET_SECRET_KEY` | `local-dev-only-change-me` | Superset 簽章金鑰，非本機環境務必更換 |

**選用：MinIO**：`docker compose --profile minio up -d` 啟動 MinIO（console :9001，並自動建立 `lakehouse` bucket）。
設定 `ECOM_LAKE_ROOT=s3a://lakehouse/lake`、`ECOM_S3_ENDPOINT=http://minio:9000`，並依 [trino/catalog/delta.properties](trino/catalog/delta.properties) 內的註解改用 S3 設定。
**此路徑尚未經過完整測試**；預設的本機路徑已驗證可用。

---

## 12. 測試

```bash
make test        # 全部測試（含端到端，約 6 分鐘）
make test-fast   # 排除 @pytest.mark.slow，約 1 分鐘
```

| 測試檔 | 類型 | 驗證內容 |
|---|---|---|
| [test_silver.py](tests/test_silver.py) | 單元 | 各表驗證規則、標準化、最新版本優先、參照完整性、品質門檻 |
| [test_scd2.py](tests/test_scd2.py) | 單元 | 首次載入、屬性變更產生新版本、重跑無變化、舊資料被忽略、SCD1 覆寫 |
| [test_gold.py](tests/test_gold.py) | 單元 | 各訂單狀態的營收認列、下單時點成本與客戶分群、每日 / 客戶聚合 |
| [test_pipeline_e2e.py](tests/test_pipeline_e2e.py) | 端到端（slow） | 3 天 pipeline → 重跑第 3 天 → 回補第 2 天：Gold 完全一致；第 4 天退款重算舊日期；fact 與 agg 營收對帳；壞批次被擋下、修正後重跑成功 |
| [test_dag_integrity.py](tests/test_dag_integrity.py) | 結構 | DAG 可載入、task 順序正確（需在 Airflow 容器內執行） |

設計重點：轉換邏輯（[src/ecommerce/transforms/](src/ecommerce/transforms/)）皆為純 DataFrame 函式，與 I/O 分離，可直接以小型 DataFrame 單元測試。

---

## 13. 目錄結構

```mermaid
flowchart LR
    ROOT["Ecommerce-Batch-Analytics/"]

    ROOT --> DAGS["dags/ecommerce_daily_pipeline.py<br/>Airflow DAG（5 個可獨立重試的 task）"]
    ROOT --> SRC["src/ecommerce/"]
    ROOT --> TESTS["tests/<br/>單元測試 + 端到端測試 + DAG 完整性測試"]
    ROOT --> SCRIPTS["scripts/inspect_lake.py<br/>make inspect 使用的資料摘要腳本"]
    ROOT --> SQL["analytics/sql/<br/>Trino 分析查詢"]
    ROOT --> TRINO["trino/<br/>Delta connector 設定、註冊資料表腳本"]
    ROOT --> SUP["superset/provision_dashboard.py<br/>以 REST API 建立圖表與儀表板"]
    ROOT --> DOCKER["docker/"]
    ROOT --> DOCS["docs/<br/>資料模型、操作手冊、架構圖、儀表板截圖"]
    ROOT --> CFG["docker-compose.yml · Makefile<br/>pyproject.toml · requirements.txt<br/>（版本依 Airflow 官方 constraints 鎖定）"]

    SRC --> S1["config.py · schemas.py<br/>路徑設定、資料契約、商業常數"]
    SRC --> S2["spark_session.py<br/>Spark + Delta（+ MinIO/S3）session"]
    SRC --> S3["delta_utils.py<br/>replaceWhere / MERGE 工具"]
    SRC --> S4["quality.py · metrics.py<br/>DQ 規則引擎、執行指標"]
    SRC --> S5["datagen.py<br/>合成資料產生器（含髒資料與變更）"]
    SRC --> TF["transforms/<br/>純 DataFrame 邏輯（可單元測試）"]
    SRC --> JOBS["jobs/<br/>Airflow 呼叫的 job"]

    TF --> T1["silver.py<br/>清洗、驗證、去重"]
    TF --> T2["scd2.py<br/>通用 SCD2 / SCD1"]
    TF --> T3["gold.py<br/>事實表、聚合、營收規則"]

    JOBS --> J0["common.py<br/>共用 CLI 入口"]
    JOBS --> J1["check_source_files.py · ingest_bronze.py<br/>transform_silver.py · build_gold.py<br/>validate_outputs.py"]
    JOBS --> J2["run_pipeline.py<br/>依序執行 5 個步驟（端到端測試使用）"]

    DOCKER --> D1["airflow/<br/>Airflow + Java 17 + PySpark 映像"]
    DOCKER --> D2["superset/<br/>Superset 映像（加裝 Trino driver）"]
```

---

## 14. 已知限制與後續規劃

| 項目 | 現況 | 可能的改進 |
|---|---|---|
| 運算規模 | Spark 以 local mode 在 scheduler 容器內執行，適合單機資料量 | 改用 `SparkSubmitOperator` 提交至 Spark / EMR / Databricks 叢集 |
| 執行器 | Airflow LocalExecutor | CeleryExecutor 或 KubernetesExecutor |
| SCD2 粒度 | 日批次，同日多次變更只保留最後一次 | 若需日內歷史，改為以事件串流建立維度 |
| 晚到維度 | 找不到對應版本時退回目前版本或 `-1`，不會自動回填 | 增加晚到維度的重處理機制 |
| 物件儲存 | MinIO / S3 路徑尚未完整測試 | 補上 S3 路徑的端到端測試 |
| 來源 manifest | 只在本機 lake 時寫入檔案 | 改寫入 Delta 表，支援 S3 |
| 憑證 | 所有帳密皆為本機開發預設值 | 使用 `.env` / secrets manager，勿用於正式環境 |
| 資料表維護 | 未排程 `OPTIMIZE` / `VACUUM` | 新增維護 DAG |

---

## 15. 延伸文件

- [docs/walkthrough.md](docs/walkthrough.md)：逐步操作手冊（啟動、回補、驗證四個核心功能、儀表板）
- [docs/data_model.md](docs/data_model.md)：完整資料模型、DQ 規則清單、指標口徑、SCD 規則
