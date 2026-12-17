# rart_ml.features

- Owner: T02
- 职责：12–14 个正交特征、winsorize/rank/中性化、相关性聚类、单因子 IC。
- 输入：T01 universe + 只读行情。
- 输出：特征函数（流式，不落全市场宽面板）；`artifacts/reports/factor_ic_report.*`、`feature_dictionary.md`、`feature_clusters.json`。
- 契约：`CONTRACTS.md` §3.3、§6。
- 禁止：负向 `Ref`；用 holdout 做特征筛选。
