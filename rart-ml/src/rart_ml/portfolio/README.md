# rart_ml.portfolio

- Owner: T05
- 职责：L4 组合构建（6–8 只、权重/簇上限、换手缓冲、整手、现金缓冲）。
- 输入：T04 p 预测、T03 regime、T01 universe。
- 输出：`artifacts/signals/target_portfolio.parquet`、`portfolio_report.md`。
- 契约：`CONTRACTS.md` §3.5。
- 禁止：强行满仓；忽略整手/涨停/停牌；读取 holdout。
