# AGENTS.md — 给所有 agent 的项目共享上下文

本仓库正在从旧趋势策略切换到新策略 **RART-ML**。**开工前先读 `rart-ml/README.md`、`rart-ml/ORCHESTRATION.md`、`rart-ml/CONTRACTS.md`，再读你的任务卡 `rart-ml/tasks/T0X_*.md`。**

## 1. 当前状态

- 分支：`feat/rart-ml`（基于 `qlib` 的 `d6d0f4a`）。
- 旧趋势策略（纯动量 LightGBM 周滚动 + Top3 + 二元闸门 + 滞后熔断）的代码、脚本、旧文档已清理；旧策略失败复盘见 `rart-ml/docs/failure_postmortem.md`（必读）。
- 新策略代码统一放在 `rart-ml/src/rart_ml/`；多 agent 共享工作区是 `rart-ml/`。
- 本 session 是 **orchestra session**：负责拆任务、定契约、验收、集成；具体功能由不同 agent 实现。

## 2. 运行环境（实测，2026-11-30 / 2026-12-17 复核）

| 项 | 值 |
|---|---|
| 机器 | MacBook Air M2（Mac14,2），macOS 15.7.3 |
| CPU | **8 核（4 性能 + 4 能效）** |
| 内存 | **16 GB 统一内存**（与 GPU 共享） |
| 磁盘 | 标称 256 GB；`AGENTS.md` 记录可用曾只剩 **6~7 GB**（当前 `df` 约 30GB，按最坏情况预算） |
| Python | `/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python` |

**工程改动必须按这台机器设计**：

- 磁盘是最紧约束：不要生成全市场宽特征面板、parquet 快照、checkpoint 堆积；中间产物优先内存/分块，用完清理；日志轮转。
- 16GB 内存：qlib 一律 `kernels=1`、`joblib_backend="threading"`；LightGBM `n_jobs=1`；禁止多进程/多并发。
- 8 核被动散热：长任务优先分块/抽样/增量；能 1 分钟验证就不要跑 1 小时全量；长任务先告知。
- 新产物只写 `rart-ml/artifacts/<area>/`；单文件尽量 <100MB。

## 3. 市场数据（只读，保留在原路径）

| 数据 | 路径 | 说明 |
|---|---|---|
| qlib bin 日频 | `investment-qlib/data/source/qlib_bin/` | 6182 只、6532 天（2000-01-04~2026-12-16）；10 字段：open/high/low/close/volume/amount/factor/vwap/adjclose/change |
| 指数 | 同上 `features/sh000300` 等 | HS300/中证500/1000/800、SZ399300 自 2005-01-04；`SH000985` 到 2026-07-06 |
| ST 点阵日历 | `investment-qlib/data/source/st_info/` | 2016-08-09 起；`st_calendar.parquet` + `st_daily_snapshots.parquet` |
| 行业/上市 | `investment-qlib/data/cache/stock_basic.csv` | 静态快照（2026-08），110 行业；非 PIT；无 `delist_date` |

- 正式样本：`2016-08-09 ~ 2026-12-16`；2000–2016 仅预热/sanity（无 PIT ST）。
- 旧 `my_base_pool.txt` / `my_trend_pool.txt` 已删除；**禁止使用旧静态池、旧信号库、旧模型、旧熔断表、旧预测**。
- 旧 `investment-qlib/data/models/trend/*`、`data/trend_predictions/*` 仅历史遗留；新代码不得读取；`data/positions/*` 是实盘记录，不要动。
- 数据运维脚本保留在 `investment-qlib/src/qlib_project/`（仅数据更新/ST 日历/交易日/凭据）；旧 launchd 任务若仍指向已删除脚本会失败，需用户自行停用/改指向。

## 4. 硬规则（防重蹈覆辙）

- **禁止前视**：特征表达式禁止负向 `Ref`（标签除外）；特征只用 `<= T`；最后一日（2026-12-16）特征必须非 NaN；train/serve 信息集一致；IC/R² 量级 sanity（短周期 RankIC 稳定 >0.15 视为泄漏警报）。
- **holdout 锁**：`2025-01-01 ~ 2026-12-16` 只有 T08 在代码冻结 + 预注册后解锁；T02–T07 不得读取 holdout 标签/收益/回测结果。
- **口径**：收益用复权价；真实价 = `close/factor` 判涨跌停/整手/价格门槛；指数用 `adjclose` 或 `close/factor`，不要直接用 `$close`；`amount/volume` 单位先核对（不是元/股）。
- **先单因子，再模型**：没有单因子 OOS IC 证据不训练模型；模型只做元标签二次确认；不用过滤门/熔断救没有 alpha 的模型。
- **契约**：跨模块字段/路径以 `rart-ml/CONTRACTS.md` 为准；改契约先写 `PROPOSAL:` 给 orchestra，不要直接改。
- **文件所有权**：agent 只改自己负责的模块目录 + `handoffs/T0X.md` + `STATUS.md` 对应行；`docs/`、`CONTRACTS.md`、其他模块、市场数据只读。
- **状态**：`STATUS.md` 是唯一状态源；完成后写 `handoffs/T0X.md`，状态改 `review`；只有 orchestra 改 `done`。
- **🚫 禁止擅自 commit / push**（硬约束，2026-12-09 用户明确要求）：除非用户或 orchestra 在当前对话里明确要求，否则所有改动停在工作区，只汇报“改了什么、为什么”。允许只读 git 命令（status/diff/log）和写工作区文件。
- 提交信息（当被授权时）用中文，`type(scope): 摘要`，正文写清根因与验证数据。
- 测试不得联网、不得真发邮件、不得写市场数据。

## 5. 常用入口

```bash
PY=/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python
cd /Users/zhuhongduo/Code/investment
export PYTHONPATH=rart-ml/src

# 数据运维（旧包，保留）
$PY -m qlib_project.scripts.is_trading_day
$PY -m qlib_project.scripts.update_st_calendar --build-only
/bin/zsh investment-qlib/src/qlib_project/scripts/run_daily_data_update.sh

# 新系统测试（待各 agent 建立）
$PY -m pytest rart-ml/tests -q
```

## 6. 关键路径

| 东西 | 路径 |
|---|---|
| 多 agent 共享工作区 | `rart-ml/` |
| 协作协议/看板/契约 | `rart-ml/ORCHESTRATION.md`、`STATUS.md`、`CONTRACTS.md` |
| 策略设计/数据审计/验收 | `rart-ml/docs/strategy_design.md`、`data_audit.md`、`acceptance.md` |
| 旧策略失败复盘 | `rart-ml/docs/failure_postmortem.md` |
| 任务卡 | `rart-ml/tasks/T01_*.md` … `T08_*.md` |
| 新代码包 | `rart-ml/src/rart_ml/` |
| 产物 | `rart-ml/artifacts/` |
| 市场数据 | `investment-qlib/data/source/qlib_bin/`、`st_info/`、`data/cache/stock_basic.csv` |
| 数据运维脚本 | `investment-qlib/src/qlib_project/` |
