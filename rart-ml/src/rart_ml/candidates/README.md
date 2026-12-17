# rart_ml.candidates

- Owner: T03
- 职责：L2 趋势候选规则（中期趋势 + 短期回调/突破 + 不追高 + 质量过滤）。
- 输入：T01 universe、T02 特征/标签。
- 输出：`artifacts/events/trend_candidates_dev_valid.parquet`、`candidate_stats.md`。
- 契约：`CONTRACTS.md` §3.3。
- 禁止：用 T+1 信息生成 T 日候选；放宽规则凑候选数。
