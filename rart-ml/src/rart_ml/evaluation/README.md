# rart_ml.evaluation

- Owner: T08（独立评估/红队）
- 职责：泄漏五关复核、holdout 最终评估、随机基准、block bootstrap/DSR、Go/No-Go 报告。
- 输入：所有模块产物（只读）。
- 输出：`artifacts/reports/acceptance_report.md`、`leakage_audit.md`、`holdout_report.md`、`go_no_go.json`。
- 契约：`docs/acceptance.md`。
- 禁止：修改实现代码/调参/替实现者修 bug；重复跑 holdout。
