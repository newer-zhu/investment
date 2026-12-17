# T07 — 风控、运维与影子上线

- 负责人：风控/运维工程师
- 依赖：T05、T06
- 负责目录：`rart-ml/src/rart_ml/risk/`、`rart-ml/src/rart_ml/ops/`、`tests/test_risk_*.py`、`tests/test_ops_*.py`
- 产物目录：`rart-ml/artifacts/ops/`
- 必读：`docs/strategy_design.md` §3-L5、`docs/acceptance.md` §5、`docs/failure_postmortem.md`

## 目标

把研究系统变成可每日运行、可监控、可回滚的实盘前系统：止损/回撤阶梯/模型健康熔断、信号库、每日流水线、影子模式、对账与 runbook。**未过 T08 验收不得投入真钱。**

## 交付物

1. `risk/stops.py`：硬止损、移动止损、MA60 破位、时间止损；T+1/涨跌停/停牌处理。
2. `risk/drawdown_ladder.py`：组合回撤 -8% 减半、-12% 清仓；恢复条件（R>0.5 且 5 日不新低）。
3. `risk/model_health.py`：滚动 60 日 OOS IC/校准/命中率；三层 warn→减半→停买；只测可执行组合；**始终计算并写信号库**。
4. `ops/signal_store.py`：版本化信号库（日期、标的、p、目标权重、regime、model_vintage、数据版本）；原子写；幂等；manifest。
5. `ops/daily_pipeline.py`：每日流程（数据新鲜度检查 → 更新信号 → 组合 → 风控 → 输出/邮件/CSV）；数据缺失 fail-safe（不新开仓，不误放行）；信号维护与交易闸门解耦，避免死锁。
6. `ops/shadow.py`：60 日影子模式（0 资金），记录信号/模拟成交/持仓/滑点/对账差异。
7. `ops/monitor.py`：数据新鲜度、特征 NaN、预测分布、IC/校准、回撤、换手、滑点、异常告警。
8. `artifacts/ops/shadow_log.parquet`、`runbook.md`（启动/停止/回滚/故障处理/launchd 说明）、`manifest.json`。
9. 测试：熔断不冻结信号库、stale/error 不放行、数据缺失 fail-safe、原子写、幂等、涨跌停卖出顺延。

## 验收标准

- 60 个交易日影子：无漏信号；信号/模拟成交/持仓逐日对账差异 <1%；无死锁/陈旧库。
- 压力测试：停牌、涨跌停、数据中断、训练失败、特征 NaN、信号库损坏场景均有明确 fail-safe。
- 每日流水线耗时/内存在 16GB/磁盘约束内；日志轮转；产物 <50MB。
- 模型健康三层可复现；与 regime 解耦；可配置 `warn/block`，默认 `warn` 直到验收。
- runbook 能让用户手动执行/回滚；launchd 变更只给命令，不擅自 bootstrap（见 AGENTS）。
- 不读取 holdout；不接真实资金；不自动发邮件给真实收件人（测试用停用/改收件人）。

## 非目标

- 不修改 T01–T06 逻辑；不改策略参数；不做实盘下单。
