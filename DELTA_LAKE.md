# Delta Lake 在本專案中的應用

本文件說明本專案用到哪些 Delta Lake 功能、各自用在哪裡、解決了什麼問題，以及有哪些功能尚未使用。

本專案用了 7 項 Delta Lake 功能，最核心的是交易紀錄（`_delta_log`）、`replaceWhere` 和 `MERGE`。它們讓「重跑」和「修改既有資料」都能安全完成，[README](README.md) 裡的四個問題都靠它們實現。

文中的實例數字取自 2024-01-07 這批執行後，各表 `_delta_log` 的交易紀錄。

---

## 用到的 Delta Lake 功能

### 1. 交易紀錄與 ACID：每次寫入要嘛完整成功，要嘛完全沒發生

**運作方式**：每張 Delta 表都有一個 `_delta_log/` 目錄。每次寫入時：

1. Spark 先寫出新的 parquet 檔。
2. 再提交一個 JSON 檔，記錄這次加入（`add`）和移除（`remove`）了哪些檔案。

只有這個 JSON 提交成功，這次寫入才算生效。讀取的人只看最新一次提交的狀態。

**用在哪裡**：所有表都是。

**解決的問題**：

- **寫到一半失敗，表也不會壞掉**：如果只用一般的 parquet 檔，job 寫到一半失敗，目錄裡會留下一部分新檔案，下次讀取就會讀到不完整的資料。用 Delta 的話，沒提交就等於沒發生。
- **讀取和寫入可以同時進行**：Trino 查詢的同時，Spark 可能正在寫入。Trino 只會看到某一個完整版本，不會看到寫到一半的狀態。
- **品質門檻失敗時，Silver 保持原樣**：門檻檢查失敗時，Silver 的寫入根本不會發生；前面已寫入的 Quarantine 則是另一個獨立且完整的交易。

### 2. `replaceWhere`：只取代表中的特定範圍

**運作方式**：用 `mode("overwrite")` 搭配 `replaceWhere` 條件，在同一個交易裡刪除符合條件的資料、寫入新資料。Delta 也會檢查寫入的每一列是否都符合條件，不符合就讓整個交易失敗。

**用在哪裡**（都透過 [delta_utils.py](src/ecommerce/delta_utils.py) 的 `overwrite_where`）：

| 條件類型 | 表 | 條件 |
|---|---|---|
| 分區欄位 | Bronze、Quarantine、Silver 的 `products` 和 `customers` | `_batch_date = '<當天>'` |
| 一般資料欄位（表沒有分區） | `gold/agg_daily_sales` | `order_date IN (受影響的日期)` |

**解決的問題**：

- **可以安全重跑**：若改用 append，重跑同一天資料就會重複；若整張表 overwrite，又會把其他天的資料一起刪掉。`replaceWhere` 只取代當天那一段。
- **增量重算**：`agg_daily_sales` 只重寫受影響的日期，不必整表重建。實際例子是 1/7 那一批：一次取代了 7 個日期，刪除 36 列、寫入 42 列。
- **防止寫錯範圍**：如果程式出錯，產生了其他日期的資料，交易會直接失敗，不會悄悄寫進別天的範圍。

### 3. `MERGE`：依主鍵 upsert，可加條件

**運作方式**：把新資料和既有的表依主鍵做 join。對得上的列可以加條件更新，對不上的列就插入，整個過程是一個交易。

**用在哪裡**：

| 用途 | 表 | 重點 |
|---|---|---|
| 一般的 upsert | `silver/order_items`、`gold/fact_sales`、`gold/agg_customer_orders` | 依主鍵更新或新增 |
| **有條件的** upsert | `silver/orders` | 只有新資料的 `updated_at` 較新才更新 |
| SCD2 | `dim_customer`、`dim_product`（[scd2.py](src/ecommerce/transforms/scd2.py)） | 一次 MERGE 同時「關閉舊版本、插入新版本」 |
| SCD1 | 同上 | 用另一次 MERGE 覆寫名稱、email |

**解決的問題**：

- **訂單狀態會變動**：同一筆訂單每天可能以新的狀態再出現一次。`MERGE` 把它更新成最新狀態，不會產生重複的訂單。
- **回補時狀態不會倒退**：有條件的 MERGE 會拒絕較舊的資料，所以先處理 1/5、再回補 1/3，已出貨的訂單也不會被改回「已付款」。
- **SCD2 版本保持一致**：「關閉舊版本」和「插入新版本」在同一個交易裡完成，不會出現舊版本已關閉、新版本卻還沒插入的狀態，也不會有兩個目前版本並存。

如果不用 Delta，只用一般的 parquet 檔，要更新特定的列，只能讀出整張表、在記憶體裡修改、再整表重寫，而且沒辦法做到原子性。

### 4. 分區：依 `_batch_date` 分目錄存放

**運作方式**：Bronze、Quarantine、Silver 的 `products` 和 `customers` 依 `_batch_date` 分區，存成 `_batch_date=2024-01-07/` 這樣的子目錄。Delta 在交易紀錄裡記錄每個檔案屬於哪個分區。

**解決的問題**：

- **讀取時只讀當天**：Silver 只讀當天的 Bronze、Gold 維度只讀當天的變更紀錄，`filter(_batch_date == ...)` 會直接跳過其他日期的檔案。
- **取代時只動一個分區**：`replaceWhere` 只需要換掉一個分區的檔案，不必掃描或重寫其他資料。

### 5. 表格歷史（`history()`）：讀取操作的統計數字

**運作方式**：每次提交都會在交易紀錄裡記下操作類型、參數和統計數字（`operationMetrics`）。

**用在哪裡**：[scd2.py:163-173](src/ecommerce/transforms/scd2.py#L163-L173) 在 SCD1 的 MERGE 前後各讀一次 `target.history(1)`：

- 用版本號判斷這次 MERGE 有沒有真的產生新版本。
- 用 `numTargetRowsUpdated` 取得實際更新了幾列，寫進 metrics。

**解決的問題**：不必另外算一次，就能知道 MERGE 實際改了多少資料。同一份交易紀錄也能用來檢查任何一次寫入；例如 1/7 那一批，`silver/orders` 的 MERGE 記錄為更新 231 列、新增 98 列。

### 6. 結構檢查（Schema enforcement）

**運作方式**：這是 Delta 的預設行為，不需要另外設定。寫入的欄位或型別和表的結構不符時，寫入會被拒絕。程式裡沒有開啟 `mergeSchema` 或 `overwriteSchema`。

**解決的問題**：程式修改後，如果某一層的輸出欄位變了，寫入會直接失敗，而不是悄悄寫出結構不一致的資料，讓下游讀錯。

### 7. 開放格式：Spark 寫入、Trino 讀取

**運作方式**：Delta 表就是 parquet 檔加上 `_delta_log`，任何支援 Delta 的引擎都能讀。Trino 用 `delta_lake` connector，透過 `register_table` 把 Spark 寫出的路徑註冊成資料表（[register_tables.sh](trino/register_tables.sh)）。

**解決的問題**：

- **計算和查詢分開**：Spark 負責計算，Trino 負責查詢，兩者讀同一份檔案，不需要把資料匯出到另一個資料庫。
- **自動看到最新資料**：Trino 每次查詢都讀最新的交易紀錄，pipeline 寫入新資料後，Superset 儀表板會自動反映。

### 啟用方式

[spark_session.py](src/ecommerce/spark_session.py) 做了三件事：

1. 設定 `DeltaSparkSessionExtension` 和 `DeltaCatalog`，讓 Spark 能處理 Delta 表。
2. 用 `configure_spark_with_delta_pip` 載入 Delta 的 jar。
3. [delta_utils.py](src/ecommerce/delta_utils.py) 用 `DeltaTable.isDeltaTable` 判斷表是否已存在，決定這次是第一次建表，還是增量寫入。

---

## 對應 README 的四個問題

| 問題 | 用到的 Delta 功能 | 專案自己的邏輯 |
|---|---|---|
| 重跑與回補的正確性 | `replaceWhere`、有條件的 `MERGE`、ACID | 以 `{{ ds }}` 決定處理範圍、代理鍵由雜湊產生（每次相同） |
| 歷史數據受後續事件影響 | `replaceWhere`（一般資料欄位）、`MERGE` | 找出受影響的訂單、日期和客戶 |
| 維度屬性隨時間變化 | `MERGE`（SCD2 + SCD1） | 生效區間、point-in-time join |
| 資料品質 | ACID（失敗時不留下寫到一半的資料）、結構檢查 | 驗證規則、Quarantine、無效比例門檻、23 項產出檢查 |

可以看出分工：**Delta 保證「寫入」這個動作安全可靠，但「該寫什麼、寫到哪個範圍」仍要靠專案自己的邏輯判斷**。

---

## 沒有用到的功能

| 功能 | 現況 | 可以怎麼用 |
|---|---|---|
| Time travel（`versionAsOf`）、`RESTORE` | 未使用 | 查詢某一天重跑前的資料，或把表回復到出錯前的版本 |
| `VACUUM` | 未執行 | `replaceWhere` 和 `MERGE` 被取代的舊檔案仍留在磁碟上。目前 `data/lake` 共 375 個 parquet 檔、5.9 MB，長期執行需要定期清理 |
| `OPTIMIZE`、Z-order | 未使用 | 每天的小檔案會越積越多，合併後可以讓查詢更快 |
| Deletion vectors | 未啟用 | 目前更新時會重寫整個檔案。1/7 的 `fact_sales` 為了更新 518 列，連帶複製了 840 列沒變動的資料；啟用後只需標記被刪除的列，不必重寫整個檔案 |
| Change Data Feed | 未啟用 | 直接取得某個版本之後改了哪些列，可以取代目前用 `_batch_date` 找受影響訂單的做法 |
| CHECK constraints | 未使用 | 把「數量 > 0」這類規則定義在表上，讓 Delta 直接拒絕違規資料 |
