# rart-ml/artifacts

派生数据/模型/回测/报告输出目录；除本 README 外默认 git 忽略。

建议子目录：

```text
artifacts/
├── universe/     # T01 daily_universe.parquet, data_quality_report.md, manifest.json
├── reports/      # T02 因子 IC/泄漏检查；T08 验收报告
├── regime/       # T03 regime_daily.parquet
├── events/       # T03 trend_candidates_dev_valid.parquet（holdout 锁定）
├── model/        # T04 predictions_oos.parquet, model_card.md, calibration.json
├── signals/      # T05 target_portfolio.parquet
├── backtest/     # T06 equity/trades/summary/benchmarks
├── ops/          # T07 shadow_log.parquet, monitor
└── tmp/          # 临时文件，用完即删
```

- 每个产物目录必须有 `manifest.json`（`CONTRACTS.md` §7）。
- 单文件尽量 <100MB；禁止全市场宽面板落盘；临时文件用完删除。
- 不覆盖别人的产物目录；不写旧 `investment-qlib/data/`。
