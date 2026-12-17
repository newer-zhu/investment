# AGENTS.md — 给所有 agent 的项目共享上下文

本文件是「开工前必读」的最小上下文，供 WorkBuddy / CodeBuddy / Claude Code / Codex / Cursor / Copilot
等所有在此目录工作的 agent 共用。**细节点到为止，权威内容看 `readme.MD` 与
`investment-qlib/docs/trend_trading_discipline.md`，不要在本文件里复述规则表。**
**改流水线（`run_gate_pipeline.sh` / `predict_day` / 信号库写入顺序）之前先看
`investment-qlib/docs/workflow.md`** —— 那里有全景图、闸门关闭日时序、熔断表口径与检查清单。

## 1. 运行环境（实测，2026-11-30）

| 项 | 值 |
|---|---|
| 机器 | MacBook Air M2（Mac14,2），macOS 15.7.3 |
| CPU | **8 核（4 性能 + 4 能效）**，不是 10 核 |
| 内存 | 16 GB 统一内存（与 GPU 共享） |
| 磁盘 | 标称 256 GB，可用 **约 6~7 GB**（`df -h /` 已到 74%） |
| Python | `/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python` |

**工程改动必须按这台机器的实际配置来设计**，具体含义：

- **磁盘是当前最紧的约束。** 只有个位数 GB 余量：不要生成大体积中间文件（全市场特征面板落盘、
  parquet 快照、模型 checkpoint 堆积都不行），中间产物优先放内存或在用完后清理；
  `mlruns/`、`logs/`、`data/models/` 会持续增长，跑全量前先看 `df -h /`。
- **内存 16 GB 且与 GPU 共享。** 全市场面板 + LightGBM 训练不要开多进程/多并发；
  qlib 一律 `kernels=1`，不要靠 `n_jobs=-1` 提速，OOM 会直接拖死整台机器。
- **8 核 / 被动散热。** 长任务（全量重训、全年回测）优先走增量（`--append`）、子集抽样、
  或复用缓存面板；能 1 分钟跑完的验证就不要跑 1 小时的全量。
- 需要长时间高负载时，先告警再执行，不要静默占满 CPU。

## 2. 踩过的坑（改代码前必看）

- **🚨 前视泄漏事故 & 模型重做起点（2026-12-17）：必读 `investment-qlib/docs/model_leak_postmortem.md`。**
  两个动量加速度因子曾用 `Ref($close, -5/-10/-20)`（qlib 负偏移=未来价），占模型 gain 80%+ 且预测日 100% NaN；
  修复后原策略无 alpha（2025 +9.4% / 2026 −0.5%），旧回测/IC/门实验结论全部作废，信号库已按干净口径重建。
  **任何新因子表达式禁止负向 `Ref`，改完必须做"最后一日非 NaN + train/serve 一致 + valid RMSE 明显优于 1.0"三项检查。**

- **qlib 多进程 spawn**：初始化必须 `kernels=1`；任何脚本/临时片段都要有
  `if __name__ == "__main__":` 保护，不能用 `python - <<PY`（会 `<stdin>` FileNotFoundError）。
- **回测必须用面板预取**（`_build_feature_panel`），逐日 `D.features` 会让全年回测从分钟级变小时级。
- **`roll_train` 是整文件覆盖**：补信号只能用 `--mode roll --append`，直接重跑会冲掉历史 pkl。
- **信号库现在有两个写入者**：`roll_train`（覆盖/`--append`）与 `predict_day`
  （每次训练后 `append_signal_history` 增量 merge，原子写）。熔断 `model_breaker` 与 IC
  研究都读这个 pkl。手动改它之前先确认没有 predict 在跑。
- **`predict_day` 的三步顺序是硬约束**：训练 → `append_signal_history` → 算熔断，统一封在
  `_cycle_and_signal_refresh()`。**任何"提前 return"都不能插在写入之前**：熔断只读信号库，
  一旦停在写入前，库停止增长、指标永远冻结，"恢复后自动解除"就不可能发生（死锁）。
  同理**闸门关闭日也必须走这条路**（不出推荐但照样写信号）——否则库冻结在关闸日，
  重开那天熔断读到陈旧指标会误放行。实测 08-27 关闸时 +1.59%，而 12-04 真实 -3.18%。
  **注意这条约束跨两层**：Python 层改了还不够，`run_gate_pipeline.sh` 的关闸分支**不能直接
  `exit 0`**（那会连 `run_daily_pipeline.sh` 都不调，Python 里的修复永远执行不到）。现方案：
  关闸期**每天照跑全量**，靠 `predict_day` 内部闸门分支做到"不出推荐，但训练+写库+发状态邮件"。
- **熔断"无法判定"等价于放行**：`compute_model_breaker` 返回 `error` 或 `stale` 时
  `triggered=False`，block 模式不会拦单。看到 🟠/⚪ 就要人工判断，别当成"模型健康"。
- **冒烟测试会真发邮件**：`ts.send_email` 打桩无效（邮件模块内部直接引用），测试前换收件人或停用。
- **规则单一事实源**：全部参数在 `src/qlib_project/constants.py::TREND_RULES`，回测 / 实盘 /
  持仓三处共用，**禁止各处分叉**。
- **数据链路在容器里**：`quirky_joliot:/investment_data/dump_qlib_bin.sh` → `data/source/qlib_bin/`；
  容器内的补丁在重建后会丢，恢复命令见 `readme.MD`。
- **launchd 只能用户自己重载**：agent 无法 `bootstrap`（返回 `5: Input/output error`），改 plist 后
  需提示用户在终端执行 `launchctl bootstrap gui/501 ...`。

## 3. 常用入口

```bash
PY=/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python
cd investment-qlib

$PY -m qlib_project.scripts.run_daily_predict --dry-run   # 当日预测（有推荐则跳过）
$PY -m qlib_project.backtest.backtest_trend               # 回测
$PY -m qlib_project.scripts.is_trading_day                # 交易日判断
FORCE=1 /bin/zsh src/qlib_project/scripts/run_daily_pipeline.sh   # 强制跑完整流水线
```

- 日志：`investment-qlib/logs/`（`daily_pipeline_*.log` / `daily_predict_*.log` / `daily_data_update_*.log`）
- 预测去重状态：`investment-qlib/logs/.daily_predict_last.txt`
- 每日流水线：launchd 每天 22:00 → 非交易日短路 → 数据更新 →（周一刷基础池）→ 预测

## 4. 协作约定

- **🚫 禁止擅自 commit / push（硬约束，2026-12-09 用户明确要求）**
  除非满足以下任一条件，否则**所有改动一律停在工作区**，改完只汇报"改了什么、为什么"，由用户自己提交：
  1. 用户在当前对话里**明确要求** commit 或 push；
  2. 用户**明确指定**当前 session 扮演 code review agent（此时允许在审查通过后提交）。

  两条都不满足时，即使改动看起来完全正确、测试全绿、用户口头说过"你看着办"，也**不许**执行
  `git commit` / `git push` / `git add -A && git commit` 之类任何写历史或推远端的操作。
  允许的只有只读命令（`git status` / `diff` / `log`）和写工作区文件。
  这条对所有 agent（WorkBuddy / CodeBuddy / Claude Code / Codex / Cursor / Copilot）生效，
  不因"任务已完成""顺手"而例外 —— 未经授权的提交会打乱用户自己的提交节奏与 review 边界。
- 提交信息用中文，`type(scope): 摘要`，正文写清根因与验证数据。
- 改策略参数必须同时给出回测对比（收益 / 夏普 / 回撤 / 笔数），只跑单点不下结论。
- 实验结论（包括"否掉的假设"）写进 `readme.MD` 或 `.workbuddy/memory/` 的当日记录，避免重复试错。
