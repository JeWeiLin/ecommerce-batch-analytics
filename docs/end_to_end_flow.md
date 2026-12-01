# 端到端流程說明

這條 pipeline 依架構圖可以分成八個階段：先由 Airflow 排程，接著依序是來源檢查、Bronze、Silver（無效資料分流到 Quarantine）、Gold、產出驗證，最後由 Trino 和 Superset 讀取結果。以下逐一說明每個箭頭的處理細節和負責的工具，並用 2024-01-07 這批的實際數字當例子。

![系統架構圖](architecture.svg)

## 總覽：架構圖上的元素與實作對照

| # | 架構圖上的元素 | 階段 | 處理工具 | 程式 |
|---|---|---|---|---|
| 0 | Airflow DAG、「SPARK JOBS」箭頭 | 排程與協調 | Apache Airflow（LocalExecutor + PostgreSQL） | [ecommerce_daily_pipeline.py](../dags/ecommerce_daily_pipeline.py) |
| 1 | Landing CSV | 來源檢查 | Python 標準函式庫（不用 Spark） | [check_source_files.py](../src/ecommerce/jobs/check_source_files.py) |
| 2 | Landing CSV → Bronze | 原樣載入 | PySpark + Delta `replaceWhere` | [ingest_bronze.py](../src/ecommerce/jobs/ingest_bronze.py) |
| 3 | Bronze → Silver | 清洗、驗證、去重 | PySpark + Delta `replaceWhere` / `MERGE` | [transform_silver.py](../src/ecommerce/jobs/transform_silver.py)、[silver.py](../src/ecommerce/transforms/silver.py)、[quality.py](../src/ecommerce/quality.py) |
| 3' | Bronze ⇢ Quarantine（INVALID 虛線） | 隔離無效資料 | 同上 | 同上 |
| 4 | Silver → Gold（橘色主線） | 建立維度、事實表、聚合表 | PySpark + Delta `MERGE` / `replaceWhere` | [build_gold.py](../src/ecommerce/jobs/build_gold.py)、[scd2.py](../src/ecommerce/transforms/scd2.py)、[gold.py](../src/ecommerce/transforms/gold.py) |
| 5 | Airflow ⇢ Ops（METRICS · DQ 虛線） | 執行指標與產出驗證 | PySpark + Delta append | [metrics.py](../src/ecommerce/metrics.py)、[validate_outputs.py](../src/ecommerce/jobs/validate_outputs.py) |
| 6 | Gold → Trino、Ops → Trino | 註冊資料表、SQL 查詢 | Trino（Delta Lake connector） | [delta.properties](../trino/catalog/delta.properties)、[register_tables.sh](../trino/register_tables.sh) |
| 7 | Trino → Superset | 儀表板 | Apache Superset（REST API 自動建立） | [provision_dashboard.py](../superset/provision_dashboard.py) |

所有資料表都存放在 `data/lake/` 下，也就是架構圖中的「DELTA LAKE」區塊。

---

## 0. Airflow DAG：排程與協調

**工具**：Apache Airflow 2.10.5。scheduler 依排程建立 DAG run，PostgreSQL 保存執行狀態，LocalExecutor 在 scheduler 容器內直接執行 task。

**流程**：

- **排程與執行日期**：每天一次（`@daily`）產生一個 DAG run，邏輯日期 `{{ ds }}` 就是這次要處理的那一天。
- **五個 task 依序執行**：

  ```
  check_source_files → ingest_bronze → transform_silver → build_gold → validate_outputs
  ```

- **兩種 operator**：
  - 第 1 個 task 用 PythonOperator，在 Airflow 的程序裡直接呼叫 Python 函式。
  - 後 4 個用 BashOperator，執行 `python -m ecommerce.jobs.<job> --batch-date {{ ds }} --run-id {{ run_id }}`。每個 task 各自啟動一個 Spark JVM（`local[*]` 模式），結束時關閉。這就是圖上「SPARK JOBS」箭頭的實際意義：**Airflow 不處理資料，只負責啟動 Spark job**。
- **順序與重試設定**：
  - `max_active_runs=1`：同一時間只執行一個 DAG run。
  - `build_gold` 設 `depends_on_past=True`：前一天成功後才處理今天。
  - 各 task 的重試次數依失敗性質設定：來源檔可能晚到，所以重試 6 次；資料品質問題重試也不會變好，所以不重試。

---

## 1. Landing CSV：來源檢查

**工具**：Python 標準函式庫（`csv`、`hashlib`），不需要啟動 Spark。

**輸入**：`data/landing/2024-01-07/` 下的 `orders.csv`、`order_items.csv`、`customers.csv`、`products.csv`。這些檔案由 [datagen.py](../src/ecommerce/datagen.py) 產生，在真實情境中則來自交易系統每日匯出。

**處理**：

1. 確認 4 個檔案都存在、有標題列、且包含 [schemas.py](../src/ecommerce/schemas.py) 定義的所有欄位。多出來的欄位只記 warning。
2. 計算每個檔案的列數與 MD5。
3. 寫出 manifest 到 `ops/manifests/2024-01-07.json`，記錄這批處理的是哪一版檔案。

**失敗時**：拋出 `SourceFileError`。Airflow 每 10 分鐘重試一次、最多 6 次，總共等待約 1 小時，之後整個 DAG run 失敗，後續 task 都不會執行。

---

## 2. Landing CSV → Bronze：原樣載入

**工具**：PySpark 的 CSV reader 讀檔，Delta Lake 以 `replaceWhere` 寫入。

**處理**（對 4 張表各做一次）：

1. `spark.read.csv(..., header=True, inferSchema=False)`：**所有欄位一律讀成字串**，不做任何轉換。這樣即使值本身有問題（例如 `2024-13-45`），也能完整保留下來。
2. 加上 6 個血緣欄位：

   | 欄位 | 內容 |
   |---|---|
   | `_batch_date` | 批次日期 |
   | `_batch_id` | 批次識別碼 |
   | `_run_id` | Airflow 的執行 ID |
   | `_source_file` | 來源檔路徑，取自 Spark 的 `_metadata.file_path` |
   | `_ingestion_ts` | 載入時間 |
   | `_row_hash` | 所有業務欄位的 SHA-256 |

3. `overwrite_where(..., "_batch_date = '2024-01-07'", partition_by=["_batch_date"])`：寫入 `bronze/<表>/_batch_date=2024-01-07/` 分區。

**輸出**：`bronze/orders`、`bronze/order_items`、`bronze/customers`、`bronze/products`。

**實例（1/7）**：`bronze/orders` 寫入 339 列，`order_items` 227 列，`customers` 19 列，`products` 4 列。

**重跑時**：只取代 1/7 這個分區，其他日期不受影響。

---

## 3. Bronze → Silver，以及 Bronze ⇢ Quarantine：清洗、驗證、去重

**工具**：PySpark 的 DataFrame 運算（`trim`、`regexp_replace`、`to_timestamp`、Window 函式），Delta 的 `replaceWhere` 與 `MERGE`。

**順序**：`products → customers → orders → order_items`。`order_items` 必須放在最後，因為它要確認自己對應的訂單和商品存在。

### 3-1. 每張表的共通處理

```
讀當天 Bronze 分區
  → 型別轉換與標準化
  → 套用驗證規則（apply_rules）
  ├─ 未通過 → 保留原始字串 + _dq_reason → Quarantine（圖上的 INVALID 虛線）
  └─ 通過   → 依主鍵去重（保留 updated_at 最新的一筆）→ Silver
```

| 步驟 | 細節 |
|---|---|
| 型別轉換 | 時間解析為 timestamp，金額轉成 `Decimal(12,2)`。數量必須符合整數格式，否則視為 NULL |
| 標準化 | 字串去除前後空白，空字串轉為 NULL。城市改成首字大寫（`"  new taipei "` → `New Taipei`）；segment 轉成 snake_case（`Small Business` → `small_business`）；email 和 status 轉小寫 |
| 驗證 | 每條規則是一個布林條件。違反的規則名稱收集成陣列，以 `;` 串接寫入 `_dq_reason`，例如 `order_ts_in_future;updated_at_in_future` |
| 參照檢查 | 只有 `order_items` 需要：分別和 Silver 的 `orders`、`products` 做 left join，找不到對應的記為 `orphan_order_id` 或 `unknown_product_id` |
| 去重 | `row_number() over (partition by 主鍵 order by updated_at desc, _ingestion_ts desc, _row_hash desc)`，只保留第 1 筆 |

**為什麼架構圖的虛線從 Bronze 出發**：無效資料是在 Silver 轉換過程中判定的，但寫進 Quarantine 的是 **Bronze 的原始值**，並附上違反原因。所以圖上的虛線表示「來自 Bronze 的原始資料」，負責處理的程式仍是 `transform_silver`。

### 3-2. 寫入順序：先隔離，再檢查門檻，最後寫入 Silver

1. **寫 Quarantine**：`overwrite_where` 寫入 `quarantine/<表>` 的當天分區。先寫這一步，所以即使後面的門檻檢查失敗，無效資料仍然查得到。
2. **品質門檻**：無效筆數 ÷ 輸入筆數超過門檻（訂單類 5%、客戶與商品 10%）時，拋出 `DataQualityError`，**Silver 不會被寫入**，task 失敗，而且不重試。
3. **寫 Silver**：依資料性質使用不同的寫法：

| Silver 表 | 寫法 | 原因 |
|---|---|---|
| `products`、`customers` | `overwrite_where`，依 `_batch_date` 分區 | 保存每天的**變更紀錄**，作為 Gold SCD2 的輸入 |
| `orders` | `merge_upsert`，主鍵 `order_id`，條件為 `updated_at` 較新 | 保存每筆訂單的**目前狀態**；回補較舊日期時，不會把狀態倒退 |
| `order_items` | `merge_upsert`，主鍵 `(order_id, product_id)` | 保存訂單明細 |

**實例（1/7 的 orders）**：Bronze 339 列，其中無效 4 列、重複 6 列。剩下的 329 列 MERGE 進 Silver：**更新 231 列**（舊訂單的狀態推進），**新增 98 列**（新訂單）。

---

## 4. Silver → Gold：建立星狀模型（圖上的橘色主線）

**工具**：PySpark 的 join、Window 函式和雜湊函式（`sha2`、`xxhash64`），Delta 的 `MERGE` 與 `replaceWhere`。

**順序**：

```
dim_product → dim_customer → fact_sales → agg_daily_sales → agg_customer_orders
```

維度必須先完成，事實表才能查到下單當時的版本；聚合表依賴事實表，所以最後做。

### 4-1. 維度表 `dim_product`、`dim_customer`（SCD Type 2）

**輸入**：Silver `products`、`customers` 中 `_batch_date = 當天` 的變更紀錄。

1. 每個 key 只保留當天最後一筆變更。
2. 只對 SCD2 欄位計算 `row_hash`：客戶是 city、segment；商品是 category、unit_cost、list_price。
3. 和目前版本（`is_current = true`）比對：
   - **新的 key**：插入，成為目前版本。
   - **hash 不同，而且生效時間較新**：以**一次 MERGE** 同時完成兩件事：
     - 關閉舊版本：`is_current = false`，`effective_to` 設為新版本的生效時間。
     - 插入新版本。
   - **hash 相同，或生效時間較舊**：不產生新版本。這樣回補較舊的日期時，維度不會倒退。
4. **SCD1 欄位直接覆寫**：客戶名稱、email、商品名稱這類欄位不保留歷史，用另一次 MERGE 覆寫到該 key 的所有版本上。
5. **代理鍵**：`xxhash64(key, effective_from)`，重建時同一版本永遠得到同一個值。

### 4-2. 事實表 `fact_sales`

1. **找出受影響的訂單**：Silver `orders` 或 `order_items` 中 `_batch_date = 當天` 的訂單，包括新訂單和狀態有變更的舊訂單。
2. **合併**：把這些訂單的明細和訂單資料 join 起來。
3. **Point-in-time join**：用 `order_ts` 對維度表做區間比對（`effective_from ≤ order_ts < effective_to`），取得下單當時的代理鍵、商品類別、成本、客戶分群與城市。找不到對應版本時，退而使用目前版本；完全找不到時，代理鍵設為 `-1`。
4. **計算金額**：
   - `gross_amount = 數量 × 單價`
   - `net_amount = gross_amount − 折扣`
   - `recognized_revenue`：只有 `paid`、`shipped`、`delivered` 三種狀態才計入
   - `cost_amount = 數量 × 下單當時的成本`
   - `gross_profit = recognized_revenue − cost_amount`
   - `refunded_amount`：只有 `refunded` 狀態才計入
5. **寫入**：`merge_upsert`，主鍵 `(order_id, product_id)`。

**實例（1/7）**：更新 518 列、新增 220 列。

### 4-3. 聚合表

| 表 | 粒度 | 增量範圍 | 寫入方式 |
|---|---|---|---|
| `agg_daily_sales` | 日期 × 類別 | 這次被改到的事實列所屬的 `order_date`，該日期整段重算 | `overwrite_where`，條件 `order_date IN (...)` |
| `agg_customer_orders` | 客戶 | 這次被改到的事實列所屬的 `customer_id` | `merge_upsert`，主鍵 `customer_id` |

**實例（1/7）**：這批資料包含 1/1～1/6 訂單的狀態變更，所以 `agg_daily_sales` 一次重算了 7 個日期（刪除舊的 36 列、寫入新的 42 列）。這就是「歷史數據受後續事件影響」的實際處理方式：**只重算受影響的範圍，不必全量重建**。

---

## 5. Airflow ⇢ Ops：執行指標與產出驗證（METRICS · DQ 虛線）

圖上的虛線從 Airflow 出發，但**實際寫入 Ops 的是各個 Spark job**，不是 Airflow 本身。Ops 底下共有三種紀錄：

| Ops 資料 | 寫入者 | 寫入時機 | 內容 |
|---|---|---|---|
| `ops/manifests/<日期>.json` | `check_source_files`（Python） | 來源檢查通過後 | 每個來源檔的路徑、列數、MD5 |
| `ops/pipeline_metrics` | Bronze、Silver、Gold 三個 job 的 `MetricsRecorder` | 每張表處理完；**失敗時同樣寫入** | 輸入、輸出、無效、重複筆數，執行時間，狀態，錯誤訊息，細節（JSON） |
| `ops/dq_results` | `validate_outputs` | 所有檢查完成後 | 每項檢查的名稱、是否通過、觀察值、預期值、嚴重度 |

兩張 Delta 表（`pipeline_metrics`、`dq_results`）都用 `mode("append")` 寫入，每次執行都會新增紀錄，保留完整的稽核軌跡。

**`validate_outputs` 的 23 項檢查**：

| 類別 | 檢查內容 | 嚴重度 |
|---|---|---|
| 主鍵 | `fact_sales` 和 `agg_daily_sales` 沒有重複主鍵 | error |
| SCD2 | 每個 key 恰好一個目前版本；版本區間有效且連續 | error |
| 金額 | 事實表營收 = 聚合表營收（容差 0.01）；沒有負營收或負數量；非營收狀態的營收為 0 | error |
| 筆數守恆 | Bronze 列數 = Silver 有效 + 隔離 + 重複；Quarantine 筆數 = metrics 記錄的無效筆數 | error |
| 批次健康度 | 當天至少有訂單；未知維度（代理鍵 `-1`）比例 ≤ 1% | warn |

任何一項 error 級檢查失敗，task 就失敗，Airflow 會把這次 DAG run 標記為失敗。

---

## 6. Gold → Trino、Ops → Trino：註冊與查詢

**工具**：Trino 483，使用 `delta_lake` connector 和檔案型的 metastore。

1. **掛載**：`data/lake` 以**唯讀**方式掛載進 Trino 容器。Trino 直接讀 Spark 寫出的 parquet 檔和 `_delta_log`，資料不需要搬移或複製。
2. **註冊**：執行 `make analytics` 時會跑 [register_tables.sh](../trino/register_tables.sh)：
   - 建立 `delta.gold` 和 `delta.ops` 兩個 schema。
   - 對 Gold 的 5 張表和 Ops 的 2 張表（`pipeline_metrics`、`dq_results`）執行 `CALL delta.system.register_table(...)`。manifest 是 JSON 檔，不是 Delta 表，所以不註冊。
   - 已經註冊過、或還沒建立的表會自動跳過，因此可以重複執行。
3. **查詢**：Trino 每次查詢都讀 `_delta_log` 的最新版本，所以 pipeline 寫入新資料後，查詢結果會自動反映，不需要重新註冊。只有新增資料表時，才需要再執行 `make analytics-refresh`。

---

## 7. Trino → Superset：儀表板

**工具**：Apache Superset，透過 SQLAlchemy 的 Trino driver 連線。

[provision_dashboard.py](../superset/provision_dashboard.py) 透過 Superset 的 REST API 自動完成以下設定：

1. 登入並取得 token。
2. 建立資料庫連線 `trino://superset@trino:8080/delta`。
3. 建立資料集：
   - Gold 的 `agg_daily_sales`、`agg_customer_orders`、`fact_sales`。
   - Ops 的 `pipeline_metrics`。
   - 一個虛擬資料集 `product_sales`：由 `fact_sales` join `dim_product` 產生，用來取得商品名稱。
4. 刪除舊的儀表板，再重建 9 張圖表和整個儀表板。

儀表板的設定完全由程式碼定義，所以重跑後結果一致。

Superset 本身不保存資料。每次開啟儀表板時，Superset 送 SQL 給 Trino，Trino 再讀 Delta 表，所以看到的永遠是 Gold 與 Ops 的最新狀態。

---

## 補充：失敗與重跑時的路徑

| 情境 | 發生的事 |
|---|---|
| 來源檔還沒送達 | 第 1 步重試約 1 小時，仍然沒有就整個 DAG run 失敗，Lake 完全不變 |
| 某張表無效比例超過門檻 | Quarantine 已寫入；Silver、Gold 不變；`pipeline_metrics` 記錄 `status = failed`；修正來源後重跑同一天即可 |
| 產出檢查失敗 | Gold 已寫入，但 DAG run 標記為失敗；`dq_results` 記錄哪一項沒通過 |
| 重跑或回補某一天 | 每一層都用 `replaceWhere` 或 `MERGE` 寫入，結果和第一次相同。`build_gold` 設了 `depends_on_past`，所以回補時會依日期順序處理 |
