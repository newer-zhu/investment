# rart_ml.data

- Owner: T01
- 职责：PIT universe、可交易性（停牌/涨跌停/一字板/上市天数）、真实价/复权价、数据质量报告。
- 输入：`investment-qlib/data/source/qlib_bin`、`st_info`、`data/cache/stock_basic.csv`（只读）。
- 输出：`artifacts/universe/daily_universe.parquet`、`data_quality_report.md`、`manifest.json`。
- 契约：`CONTRACTS.md` §3.1。
- 禁止：使用旧 `my_*_pool.txt`；修改市场数据。
