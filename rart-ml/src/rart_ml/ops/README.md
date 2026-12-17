# rart_ml.ops

- Owner: T07
- 职责：信号库、每日流水线、数据新鲜度/fail-safe、影子模式、监控、对账、runbook。
- 输入：T05/T06/T04 产物、数据更新脚本。
- 输出：`artifacts/ops/`、每日信号/日志、`runbook.md`。
- 契约：`CONTRACTS.md`、`docs/acceptance.md` §5。
- 禁止：未经 T08 验收投真钱；测试时真发邮件；修改市场数据。
