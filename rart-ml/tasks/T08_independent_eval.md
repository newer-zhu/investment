# T08 — 独立评估与泄漏红队

- 负责人：独立评估/红队（不参与 T01–T07 实现）
- 依赖：T01–T06（只读）；T07 影子结果（上线前）
- 负责目录：`rart-ml/src/rart_ml/evaluation/`（独立脚本）、`rart-ml/artifacts/reports/`
- 权限：只读所有模块与产物；**不修改**实现代码、不改契约、不调参；只写自己的评估脚本与报告。

## 目标

独立验证策略是否真的通过验收线：泄漏审计、holdout 最终评估、随机基准、成本/参数压力、DSR、失败模式；给出 Go/No-Go。**只有 T08 可以解锁 holdout。**

## 交付物

1. `evaluation/leakage_audit.py`：重跑泄漏五关（负向 Ref、最后一日非 NaN、截断重训一致、实盘信息集重放、IC/R² 量级）；抽查特征/标签/候选/模型。
2. `evaluation/holdout_eval.py`：在代码冻结 + 预注册阈值后，运行一次 holdout 2025-01-01~2026-12-16 回测；输出 `holdout_report.md`。
3. `evaluation/random_benchmark.py`：同候选池/同持有期/同数量随机组合 1000 次；p 值。
4. `evaluation/stats.py`：block bootstrap、Deflated Sharpe、试验次数校正；子区间/成本/参数邻域复核。
5. `artifacts/reports/acceptance_report.md`、`leakage_audit.md`、`holdout_report.md`、`go_no_go.json`。
6. 失败模式清单：哪些市场/参数/执行条件下策略失效；容量/流动性/整手约束；数据缺口影响。

## 验收标准（Go/No-Go）

- 逐条对照 `docs/acceptance.md`：研究线、模型线、组合线全部过线才 `GO`；任一 No-Go 则 `NO-GO` 并写清原因。
- 泄漏审计零容忍：发现任何前视/旧库/旧信号/旧池使用，直接 `NO-GO`。
- holdout 只跑一次；报告包含试验次数、参数搜索范围、数据版本、代码版本、配置哈希。
- 随机基准 p<0.05；0.50% 成本仍正；≥2/3 子区间正；参数邻域不翻号。
- 独立复现 T06 的 dev/valid 核心指标（差异在容差内）；否则说明原因。
- 报告用中文，给出“可上线/需整改/放弃”的明确建议与下一步。

## 非目标

- 不修代码、不调参、不替实现者辩护；不碰实盘。
