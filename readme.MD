# Investment — A 股量化（RART-ML 新策略工作区）

本仓库正在实现新的 A 股日频趋势策略 **RART-ML（Regime-Aware Residual Trend with Meta-Labeling，状态感知的残差趋势 + 元标签确认）**。旧趋势策略（纯动量 LightGBM 周滚动 + Top3 + 二元 MA20 闸门 + 滞后熔断）已清理，仅保留失败复盘与市场数据。

> 所有 agent 开工前先读 `AGENTS.md`，再进入多 agent 共享工作区 `rart-ml/`。

## 快速导航

| 内容 | 路径 |
|---|---|
| 多 agent 共享工作区入口 | `rart-ml/README.md` |
| 协作协议、任务依赖、交接模板 | `rart-ml/ORCHESTRATION.md` |
| 任务看板（唯一状态源） | `rart-ml/STATUS.md` |
| 跨模块数据契约/字段/路径 | `rart-ml/CONTRACTS.md` |
| 策略设计（RART-ML v1） | `rart-ml/docs/strategy_design.md` |
| 数据审计（可得性/缺口/口径） | `rart-ml/docs/data_audit.md` |
| 验收标准与统计检验 | `rart-ml/docs/acceptance.md` |
| 旧策略前视泄漏事故复盘 | `rart-ml/docs/failure_postmortem.md` |
| 任务卡 T01–T08 | `rart-ml/tasks/` |
| 新代码包 | `rart-ml/src/rart_ml/` |
| 产物（git 忽略） | `rart-ml/artifacts/` |
| 市场数据（只读） | `investment-qlib/data/source/qlib_bin/`、`st_info/`、`data/cache/stock_basic.csv` |
| 数据运维脚本（仅保留数据更新/ST 日历/交易日/凭据） | `investment-qlib/src/qlib_project/` |

## 新策略一句话

不赌短期动量延续：用**市场状态控制总仓位**，用**规则定义中期趋势 + 短期回调/突破候选**，用**元标签模型只做二次确认与排序**，用**6–8 只分散组合 + 移动止损 + 分层熔断**控制风险；先证明单因子有干净 IC，再谈模型与上线；任何一关不过就不上线。

## 关键约束

- 机器：MacBook Air M2 / 8 核 / **16GB 内存 / 256GB 磁盘**（按可用 6–7GB 最坏情况预算）；qlib `kernels=1`、LightGBM `n_jobs=1`；禁止全市场宽面板落盘/多进程/堆 checkpoint。
- 正式样本：`2016-08-09 ~ 2026-12-16`（PIT ST 从 2016-08-09 起）；holdout `2025-01-01 ~ 2026-12-16` 由 T08 解锁前禁止使用。
- 禁止负向 `Ref` 进入特征；禁止使用旧静态池/旧信号库/旧模型/旧熔断表。
- 禁止擅自 commit / push，除非用户或 orchestra 明确要求。
