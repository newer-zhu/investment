# rart_ml.model

- Owner: T04
- 职责：元标签分类器（scorecard / logistic / 浅层 LightGBM）、walk-forward、校准、模型卡。
- 输入：`artifacts/events/trend_candidates_dev_valid.parquet`。
- 输出：`artifacts/model/predictions_oos.parquet`、`model_card.md`、`calibration.json`、`feature_importance.csv`。
- 契约：`CONTRACTS.md` §3.4、§6。
- 禁止：读取 holdout；临时加特征；周度重训；`n_jobs=-1`。
