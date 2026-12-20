# Grilling Session 筆記 — Benny Stock Dashboard（濃縮版，2026-09-28 整理）

來源文件：`user_request.txt`、`market_indicators_dashboard_architecture.pdf`
本檔記錄專案 grill-me 過程拍板的決定與待解問題。舊版逐輪討論過程過長，
已濃縮成結論；只列「決定了什麼」跟「為什麼」，來回問答細節可從 git 舊版找回。

## 第八輪拍板（2026-12-20，取消策略組合排行榜）

- **Q22 取消排行榜**：專注在指標、標的資料的更新與呈現；策略由 Benny 寫死在
  `benny-data-pipeline` 的 `backtest/strategies.py`。使用者自組組合、觸發服務、
  Cloudflare Tunnel、名次快照、`strategy_lab.html` 全部不做，已寫的程式拆除。
  Q1~Q11、Q15、Q21 隨之作廢，內容可從 git 舊版（`3b1f764`）找回。
- **Q23 回測圖跟指標一起更新**：`layer3_backtest_etl` 從手動觸發改成 Dataset
  觸發——us 或 tw 的每日 DAG 寫完訊號 + 標的價格就重算全部策略、重新產生回測頁，
  一天最多兩次。用 OR 不用 AND：一邊沒跑成功不該卡住另一邊的新資料。
- **沿用的部分**：252 交易日年化（Q14）、跨市場不偷看未來（Q13）、條件式
  upsert（Q19）、價格基準（Q20）、交易標的價格每天整段重抓（Q12）。
- **交易標的價格為什麼整段重抓**：還原價每次除息都會改寫全部歷史，只抓最近幾天
  會混用不同還原基準；一個市場只有 2 檔，成本很低。起點取「表裡最早的日期」跟
  10 年前較早的那個，否則最早那段永遠不會再被重抓。
- **既有資料表**：地端 DuckDB 的 `backtest_strategy_*` 不會自動刪除，清理 SQL
  見 `benny-data-infra` README。
- **開發用 git worktree**：地端 Airflow 直接 mount pipeline 主資料夾的 `dags/`，
  在主資料夾切到開發分支，還沒測完的 DAG 會被 scheduler 載入。

## 第六輪拍板（2026-10-11，寫入方式 + 價格基準）

- **Q19 條件式 upsert**：`_updated_at` 只在值真的改變時更新。寫入從
  `INSERT OR REPLACE` 改成 `INSERT ... ON CONFLICT (自然 key) DO UPDATE ...
  WHERE 值 IS DISTINCT FROM excluded.值`，值沒變的列完全不寫。key 就是各表
  的 unique index：`bulk_insert()` 從 `duckdb_indexes()` 查（schema 是唯一
  事實來源），查不到或表沒有 `_updated_at` 就維持 `INSERT OR REPLACE`
  （fantasy 不受影響）；4 個 SQL template 把 key 寫死在各自 SQL。值欄位 =
  全部欄位 − key − `processed_at` − `_updated_at`。背景：每日 DAG 會重寫
  raw 最近 5 天、silver/dim_triggers 整段歷史，大部分是值沒變的重寫。在地端
  DuckDB 副本驗證：silver 10.5 萬列、dim_triggers 2.3 萬列重算兩次都寫入
  0 列；資料表**不會**因重疊回補多出重複列（unique key 覆寫同一列）。
- **Q20 價格基準分兩種**：`raw_stock` 改存**未還原**收盤價（`fetch.py`
  `_fetch_yfinance` 加 `auto_adjust=False`），歷史價格之後不會被除息改寫；
  `backtest_universe` 維持**還原權值價**，回測是含息總報酬，每日 DAG 的
  `fetch_backtest_universe` 整段重抓。原因：
  yfinance 預設的還原價每次除息都回頭改寫全部歷史，但每日 DAG 只重抓 5 天，
  存下來的序列會混用不同還原基準。指數不配息不受影響，會變的是 `2330.TW`
  （raw）與 SPY/SOXX/2330.TW/006208.TW（回測標的）。**UI 加說明**：
  `dashboard.html` 台積電說明註明未還原價、除息跳空的原因；
  `backtest_dashboard.html` 副標題註明回測用還原權值價、含息總報酬、252
  交易日年化。既有 raw 的 2330.TW 歷史已於 2026-10-12 用 backfill
  重抓成未還原價。

## 第五輪拍板（2026-10-07，時間欄位）

- **Q16 欄位名 `_updated_at`**：系統最後更新時間。`_` 開頭表示系統欄位；
  不叫 `updated_at` 是因為那個名字已經是各表的業務日期（`DATE`）。
  `processed_at` 維持「第一次寫入時間」，覆寫時刻意不動（先前把它當成
  bug 是 Claude 誤判，已更正）。
- **Q17 範圍**：所有會被 `INSERT OR REPLACE` 覆寫的表都加——`raw_stock`、
  `silver_stock`、`dim_triggers`、`backtest_universe`、`backtest_runs`、
  `backtest_equity_curve`、`backtest_trades`、`backtest_kpis`。
- **Q18 既有資料補值**：`_updated_at = processed_at`。10/7 重算的 6 個策略
  實際最後更新是 10/7，但這個資訊已經無法還原，下次重算才會正確。
- **實作**：infra `init_schema.sql` 的 CREATE TABLE 加欄位 + 尾端可重複
  執行的 migration（`ADD COLUMN IF NOT EXISTS` → 只補 NULL 的 `UPDATE` →
  `SET DEFAULT`；DuckDB 不允許對有 unique index 的表 `SET NOT NULL`，遷移的
  欄位沒有 NOT NULL）。pipeline `bulk_insert()` 遇到有 `_updated_at` 的表
  自動帶 `current_timestamp`；4 個 SQL template 改成寫明欄位清單、帶
  `_updated_at`、不帶 `processed_at`。副作用：`silver_stock`/`dim_triggers`
  的 `processed_at` 以前每次重算都被覆寫成最新時間，之後改成第一次寫入
  時間（符合 Q16 定義），既有資料的 `processed_at` 保持現值。
- **上線順序**：infra 跟 pipeline 兩個 PR 要一起 merge、Airflow 停著時一起
  套用——只套 schema 不更新 template，舊的「不列欄位 `INSERT ... SELECT`」
  會因欄位數不符失敗；只更新 template 不套 schema，會找不到 `_updated_at`。

## 第四輪拍板（2026-10-03，對照實際程式碼盤點）

- **Q12 交易標的價格每日更新**：`backtest_universe` 原本只靠一次性
  `backfill_backtest_universe.py` 寫入，每日 DAG 不更新，每日重算等於用舊
  價格。改成 `_build_market_dag` 加 `fetch_backtest_universe` task，依
  `BacktestTicker.market` 只抓該市場標的（us：SPY/SOXX；tw：2330.TW/
  006208.TW），寫完才發 Dataset 事件。標的照既有慣例同一張表、用 `market`
  欄位分台美，不拆表。
- **Q13 跨市場不偷看未來**：Q9 的對齊規則修正——訊號市場 ≠ 標的市場時，
  進場日是標的市場「訊號日之後」的第一個交易日（嚴格晚於訊號日）。美股 T 日
  收盤訊號，台股 T 日收盤時還不存在，不能同日進場。同市場維持訊號日收盤
  進場（跟現有 6 個策略一致）。目前 `dim_triggers` 全是美股指標，台股標的
  的組合都套跨市場規則。
- **Q14 年化用交易日數**：`engine.py` 的 `freq="D"` 讓 vectorbt 一年算
  365 列，實際一年約 252 個交易日，Sharpe 高估約 1.2 倍、CAGR 被放大。
  改設 `year_freq='252 days'`，修完重跑現有 6 個策略更新 KPI（方案四
  Sharpe 0.83 是高估值；2026-10-07 重跑後為 0.69）。

## 專案一句話摘要

全球大總經與市場情緒轉折監測系統。Airflow 每日 ETL 抓 8 大美股/總經指標寫入
DuckDB，算衍生指標與轉折點 flag，仿照 `fantasy_daily_etl` 的模式產出靜態
dashboard html、推上 GitHub Pages。

參照 repo：

- Airflow：`benny-data-pipeline`（DAG 模式仿照 `dags/fantasy_daily_etl/fantasy_daily_etl.py`）
- DuckDB：`benny-data-infra`（新專案 schema 開在 `sql/<project>/`）
- Dashboard 產出方式：仿照 `Yahoo_fantasy_dashboard/scripts/build_dashboard.py`
  （查 DuckDB → 產靜態 html → clone dashboard repo → commit + push → GitHub Pages）

## 架構總覽（已拍板，穩定）

- **指標範圍**：8 大美股/總經指標（DGS10、DGS2、T10Y2Y、VIX、SPX、IXIC、
  SOX、DJI、RUT）+ 2 檔台股（^TWII、2330.TW）+ 3 個合成 ratio 指標
  （101=SOX/SPX、102=DJIA/Nasdaq、103=RUT/SPX，components 記在 `INDEX_MAP`）。
  DGS10/DGS2/T10Y2Y 三者都留：前兩者服務「顯示殖利率水準」、T10Y2Y 服務
  「倒掛/解倒掛 trigger」，用途不同。
- **三層架構**：Layer 1 `raw_stock`（原始資料）、Layer 2 `silver_stock` +
  `dim_triggers`（MA/RSI/ratio + 轉折點 EAV 表，`dim_triggers` 用
  `trigger_type` 區分 STATE/ENTRY/EXIT，STATE 每天寫、ENTRY/EXIT 只在跨越
  當天寫；要看寬表自己開 DuckDB `PIVOT` view，不改底層表）、Layer 3 gold
  （VectorBT 回測，`backtest_runs`/`backtest_equity_curve`/`backtest_trades`/
  `backtest_kpis` 四張表，key=`(strategy_name, ticker)`，重跑覆寫、不留
  歷史版本）。
- **DuckDB schema**：單一 schema `stock_dashboard`，`raw_stock`/
  `silver_stock` 用 `market` 欄位（'tw'/'us'）區分國家，不按國家拆 schema。
  `updated_at` 型別 `DATE`（業務日期，無 intraday 意義）、`processed_at`
  型別 `TIMESTAMP`（**第一次寫入**時間，覆寫時保留）、`_updated_at` 型別
  `TIMESTAMP`（**系統最後更新**時間，每次寫入都更新，2026-10-07 加，見
  Q16~18）。無 FK constraint（配合每天整表重算）。
- **Airflow**：兩個獨立 DAG（`us_market_daily_etl`/`tw_market_daily_etl`，
  排程時間對不上故拆開），task chain `fetch_raw → load_raw →
[compute_ma_rsi, compute_ratios] → update_dashboard`，全掛
  `pool="duckdb_writer"`。Layer 3 是獨立的 `layer3_backtest_etl` DAG。
- **Backfill**：一次性 bulk 抓 2 年歷史（非 Airflow `catchup=True` 逐日，
  避免 rate limit），只灌 `raw_stock`/`silver_stock`，不碰 dashboard html；
  daily 跟 backfill 共用同一份 layer 2 重算 SQL。Layer 3 回補 10 年。
- **Dashboard**：靜態 html，clone `benny-stock-dashboard`（public repo，
  GitHub Pages 免費方案要求），`scripts/build_dashboard.py` 產出、git push。
  查詢視窗上限 2 年（DB 層不設 retention，永久保留給 Layer 3 用）。
- **資料源**：美股/總經用 FRED + yfinance；台股放棄 TWSE OpenAPI（只有
  當日快照、無歷史區間查詢）改用 yfinance（^TWII + 2330.TW），跟美股共用
  同一套 fetch/upsert 程式碼。無 fallback 資料源，失敗就在 dashboard 標紅
  `updated_at`。交易日曆判斷（`pandas_market_calendars`，美股查 NYSE、
  台股查 XTAI）已拍板要做，避免休市被誤報成資料異常。
- **常數集中管理**：`dags/stock_dashboard_etl/constants/index_map.py` 是
  唯一事實來源（`IndexDef` dataclass，真實指標填 `ticker`+`source`，合成
  指標填 `components`），`ratio_sql_params()` 動態產生 SQL 給
  `compute_silver_ratios.sql`，不再手寫死對照表。只有 `stock_dashboard_etl`
  會用，放自己資料夾底下，不升到頂層 `dags/config/`。

## 已完成的開發（Step 1-5，2026-08-12 ~ 2026-08-19）

1. `benny-data-infra/sql/stock_dashboard/init_schema.sql`：`raw_stock`/
   `silver_stock`/`dim_triggers` 三張表，數值欄位用 `DOUBLE`（非草稿的
   `FLOAT`，避免累積誤差），PK/unique index 欄位改 `NOT NULL`。
2. `index_map.py` 常數檔（`IndexDef` dataclass 統一真實/合成指標，
   `real_indices_for()`/`synthetic_indices_for()` helper）。
3. 兩個 DAG 骨架（task chain 見上）+ backfill script（`benny-data-pipeline/
dags/scripts/backfill_stock_dashboard.py`，只灌 raw/silver 兩張表）。
4. Trigger SQL（`compute_triggers.sql`：殖利率倒掛、VIX 恐慌閾值 30/
   極度恐慌 35、SPX 均線金死叉、RUT-SPX 200SMA 突破、DJI-IXIC 20日動量
   ROC>+3%、SOX-SPX 252 交易日新高破底）+ 月線 MACD 獨立 `PythonOperator`
   task（`etl/macd.py`，DuckDB 無遞迴函數改用 pandas，計算步驟拆開命名
   `monthly_close → ema_12 → ema_26 → macd_line → signal_line` 求可讀性）。
5. `update_dashboard_fn` + `benny-stock-dashboard/scripts/build_dashboard.py`
   完整版（真實指標讀 `raw_stock`、合成指標讀 `silver_stock` 的 RAW 列，
   trigger 疊 markPoint，RSI/MACD 子圖依資料存在自動顯示/隱藏）。
6. CI/CD 修正：`benny-data-infra/local/init_db.py` 改掃
   `sql/*/init_schema.sql` 全部執行（原本寫死只讀一個檔，漏掉新 schema
   部署）；三份 repo 的 README 架構圖/CI-CD 描述互相對齊。

## Layer 3 回測（2026-09-06 已完成並 merge master）

10 年回補（2016-09-06~2026-09-03），`layer3_backtest_etl` DAG、
`output/backtest_dashboard.html` 產出並 push。6 個寫死策略（方案一/三×2/
四/五）已跑通，`benny-data-pipeline` PR #9/#10/#11 與 `benny-data-infra`
的 Layer 3 schema 都已 merge master。代表結果：方案四（SPX 金叉死叉 vs SPY）
6 次交易、總報酬約 147%、勝率 83.3%；Sharpe 原本記錄 0.83 是 365 天年化的
高估值，2026-10-07 改 252 交易日重算後是 0.69（全部策略修正後 KPI 見
「寫死策略 KPI 紀錄」）。

## Layer 1/2 Dashboard 優化（2026-09-06 已完成）

美台股合併 html、multi-select 疊圖、指標定義 glossary、交易日曆判斷、
`_STATE` 背景著色、座標軸文字說明（Y 軸線性共用，波動幅度最大的指標撐開
軸範圍，非原始數值大小決定——只加文字沒做 log scale/雙軸）、ECharts
`dataZoom`（滾輪/拖拉縮放，純前端不用重查 DB）、手機版面
（viewport + media query，filter/KPI/圖表/字級都做了響應式）。手機閱讀
模式已做完（原本 backlog 項目提前做掉）。

**驗證缺口**：手機版面自動化環境 `resize_window` 測不出真實窄螢幕效果，
只驗證過 CSS class/id 對得到真實元素、語法合法，**還沒有人肉眼在手機或
裝置模擬器上確認過實際排版**——Benny 待辦。

## 寫死策略 KPI 紀錄

**修正後的 6 個寫死策略 KPI**（2026-10-07，252 交易日年化）。
`sox_spx_ratio_rotation` 兩列是修正偷看未來**之前**的數字，2026-10-14 重跑後
2330.TW 總報酬 1084.9%、006208.TW 581.3%；最新數字一律看 `backtest_kpis`：

| 策略 | 標的 | 總報酬 % | CAGR % | Sharpe | 最大回撤 % | 勝率 % | 交易次數 |
|---|---|---:|---:|---:|---:|---:|---:|
| `extreme_fear_dip_buy_120d` | SPY | 183.90 | 11.03 | 0.93 | -28.32 | 100.0 | 5 |
| `extreme_fear_dip_buy_60d` | SPY | 95.95 | 6.98 | 0.67 | -28.32 | 80.0 | 5 |
| `sox_macd_rotation` | SOXX | 710.95 | 23.36 | 0.88 | -40.57 | 66.7 | 6 |
| `sox_spx_ratio_rotation` | 006208.TW | 623.66 | 22.77 | 1.31 | -27.45 | 100.0 | 4 |
| `sox_spx_ratio_rotation` | 2330.TW | 1214.63 | 30.64 | 1.30 | -27.63 | 100.0 | 4 |
| `spx_golden_death_cross` | SPY | 147.30 | 9.50 | 0.69 | -33.72 | 83.3 | 6 |

Benny 手動待辦：手機肉眼確認 dashboard 排版。
