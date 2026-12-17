# T06 — 回测与验证

- 负责人：回测工程师
- 依赖：T01–T05
- 负责目录：`rart-ml/src/rart_ml/backtest/`、`tests/test_backtest_*.py`
- 产物目录：`rart-ml/artifacts/backtest/`
- 必读：`docs/strategy_design.md` §3-L5、`docs/acceptance.md` §3、`CONTRACTS.md` §3.6

## 目标

实现真实可执行、扣费、无前视的事件驱动回测；在 **dev/valid** 上评估组合与稳健性，输出完整绩效/交易/归因/基准对比。**holdout 2025–2026 只在 T08 解锁后由 T08 运行；T06 不跑 holdout。**

## 交付物

1. `backtest/engine.py`：事件驱动日频回测；T 收盘决策 → T+1 收盘（base）/VWAP（敏感性）成交；T+1、涨跌停/停牌/一字板、100 股整手、现金、成本、分红/复权处理。
2. `backtest/costs.py`：佣金 0.025–0.05%/边、印花税 0.05% 卖、滑点 0.05–0.15%/边；base 往返 0.30%、stress 0.50%。
3. `backtest/metrics.py`：年化收益/超额（vs HS300、等权主板池）、Sharpe/Sortino/MDD/Calmar、换手、胜率、PF、暴露、β/α、持有期、回撤。
4. `backtest/benchmarks.py`：HS300、等权主板池、随机趋势候选（同候选数/同持有期，1000 次重抽）。
5. `backtest/robustness.py`：子区间（2016–2018、2019–2021、2022–2024）、参数邻域 ±20%、成本 0.30/0.50%、执行滞后（T+1 收盘/VWAP/开盘）、block bootstrap / Deflated Sharpe、试验次数记录。
6. 产物：`equity.parquet`、`trades.parquet`、`summary.json`、`benchmark_comparison.md`、`cost_sensitivity.md`、`parameter_neighborhood.md`、`bootstrap_dsr.md`、`run_manifest.json`。
7. 测试：无前视、涨停买不进/跌停卖不出、停牌、整手、成本、现金不为负、T+1。

## 规则（v1）

- 退出：硬止损 -8% 或 -1.5×ATR20（取紧者）；盈利 +5% 后移动止损 2×ATR20；持有≥3 日跌破 MA60 连续 2 日；时间止损 15 日（可选延到 25 日，需报告）；不设固定止盈。
- 组合回撤阶梯：-8% exposure 减半、-12% 清仓；恢复条件见设计文档。
- 成本/滑点必须计入；涨停/一字板买入拒单、跌停卖出顺延次日；停牌不能交易。
- 基准必须同成本/同资金口径；随机基准用同一候选池/同一持有期/同一数量，1000 次。
- 报告必须诚实列出：试验次数、参数搜索范围、失败配置、holdout 未跑声明。

## 验收标准

- 无前视：回测信号只依赖 <=T 数据；T+1 成交；与 T04/T05 产物逐日对齐。
- dev/valid 绩效：年化超额 ≥4%、Sharpe ≥0.9、MDD ≤15%、Calmar ≥0.5、单边换手 600–900%、胜率 ≥50%、PF ≥1.3、随机基准 p<0.05、0.50% 成本仍正、≥2/3 子区间正（若未达，写报告退回 T02/T03/T05，不调参硬凑）。
- 参数邻域 ±20% 不翻号；执行滞后结论不翻转。
- 内存 <4GB；回测 <10 分钟（2016–2024）；产物 <50MB。
- 不读取 holdout 标签/收益；不生成 holdout 报告。

## 非目标

- 不做 holdout 最终验收（T08）、不做实盘运维（T07）。
