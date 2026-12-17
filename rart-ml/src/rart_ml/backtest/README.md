# rart_ml.backtest

- Owner: T06
- 职责：事件驱动回测、成本/滑点、T+1/涨跌停/停牌/整手、基准、稳健性与统计检验。
- 输入：T05 目标组合、T01 行情/可交易性、T03 regime。
- 输出：`artifacts/backtest/equity.parquet`、`trades.parquet`、`summary.json`、基准/成本/参数/DSR 报告。
- 契约：`CONTRACTS.md` §3.6。
- 禁止：跑 holdout（T08 解锁后由 T08 跑）；用未来数据成交；忽略成本。
