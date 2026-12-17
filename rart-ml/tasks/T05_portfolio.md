# T05 — 组合构建

- 负责人：组合工程师
- 依赖：T03（候选/regime）、T04（p 预测）
- 负责目录：`rart-ml/src/rart_ml/portfolio/`、`tests/test_portfolio_*.py`
- 产物目录：`rart-ml/artifacts/signals/`
- 必读：`docs/strategy_design.md` §3-L4、`CONTRACTS.md` §3.5

## 目标

把 L2 候选 + L3 概率 p + L1 regime 转成 **可执行的目标组合**：6–8 只、单票/行业/簇上限、换手缓冲、100 股整手、现金缓冲；输出给 T06 回测与 T07 实盘。

## 交付物

1. `portfolio/construction.py`：`build_portfolio(signals, regime, universe, holdings, config)`。
2. `portfolio/sizing.py`：等权 × exposure 或 inverse-vol 风险平价；单票 ≤15%；整手取整；现金缓冲 2–5%；无杠杆。
3. `portfolio/turnover.py`：续持/换仓规则（p 前 60% 且趋势未破续持；新票 p 需高出现有 ≥0.05；不满足不交易）。
4. `portfolio/cluster.py`：行业/相关性簇上限（同一簇 ≤25%，最多 2 只）；高波动风格 ≤35%。
5. `artifacts/signals/target_portfolio.parquet`（§3.5，仅 dev/valid）、`portfolio_report.md`（持仓数、现金、簇分布、换手、换仓原因）、`manifest.json`。
6. 测试：权重和≤1、单票/簇上限、整手、涨停/停牌不买、不足 5 只合格持币、换手缓冲。

## 规则（v1）

- 持仓 6–8 只（4 万本金：8×5k，真实价 ≤50；资金 10 万后可 10–12 只）。
- 只买 `p_calibrated >= p_threshold`（默认 0.55，T05 在 valid 上校准；同时取 top 20–30% 较严者）；不足 5 只合格 → 持币/降低仓位，不强行填满。
- 排序按 p 降序；同簇最多 2 只；单票 ≤15%；簇 ≤25%；高波动 ≤35%。
- 现有持仓：p 仍在前 60% 且 `close > MA60` → 续持；否则进入卖出候选；新票 p 必须比被替换票高 ≥0.05 才换。
- 周度调仓（与 T03 regime 更新日一致）；目标单边换手 600–900%/年。
- 目标权重按 regime `exposure_target` 缩放；现金比例 = 1 - 股票权重；现金缓冲 ≥2%。
- 权重取整到 100 股：用真实价与可用资金计算；不足 1 手的候选跳过并记录原因。
- 所有输入只用 T 日及之前；T+1 执行由 T06/T07 处理。

## 验收标准

- 目标组合权重合法（无负权重、无杠杆、单票/簇/持仓数不超限、整手）。
- 换手/现金/持仓数在目标区间；`portfolio_report.md` 可解释每次换仓原因。
- 不读取 holdout；不修改 T04 预测；不直接写回测结果。
- 内存 <2GB；产物 <20MB。
- 与 T06 接口对齐：T06 只需 `target_portfolio` + 行情即可回测。

## 非目标

- 不做回测、不做退出规则（T06/T07）、不做实盘下单。
