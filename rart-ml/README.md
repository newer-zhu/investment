# rart-ml（多 agent 共享工作区）

这是新策略 **RART-ML（Regime-Aware Residual Trend with Meta-Labeling，状态感知的残差趋势 + 元标签确认）** 的统一实现工作区。不同 agent 按功能模块领取任务，只改自己负责的目录；本 session 作为 orchestra session 负责拆解、接口、验收与集成。

## 1. 当前状态

- 分支：`feat/rart-ml`（基于已推送的 `qlib` 提交 `d6d0f4a`）
- 旧趋势策略代码已清理；市场数据保留在原路径（只读）。
- 当前阶段：**阶段 0/1 之间** —— 研究协议、数据审计、任务卡已就绪，等待各 agent 领取 T01–T08。
- 旧策略的失败复盘：`rart-ml/docs/failure_postmortem.md`（所有 agent 开工前必读）。

## 2. 目录

```text
rart-ml/
├── README.md                 # 本文件：入口、快速上手
├── ORCHESTRATION.md          # 多 agent 协作规则、任务依赖图、交接协议
├── STATUS.md                 # 任务看板（唯一状态源）
├── CONTRACTS.md              # 跨模块数据契约、路径、字段、口径
├── docs/
│   ├── strategy_design.md    # RART-ML 完整设计（策略/特征/标签/组合/风控）
│   ├── data_audit.md         # 数据可得性、缺口、口径审计
│   ├── acceptance.md         # Go/No-Go 验收线、统计检验、holdout 规则
│   └── failure_postmortem.md # 旧趋势策略前视泄漏事故复盘
├── tasks/
│   ├── T01_data_pit.md
│   ├── T02_features_labels.md
│   ├── T03_regime_candidates.md
│   ├── T04_meta_label_model.md
│   ├── T05_portfolio.md
│   ├── T06_backtest_validation.md
│   ├── T07_risk_ops.md
│   └── T08_independent_eval.md
├── src/rart_ml/              # 新代码包（按功能分目录，见各目录 README）
├── configs/                  # 配置文件（不放密钥；密钥走 .env / config.ini）
├── artifacts/                # 派生数据/模型/回测产物（git 忽略，除 README）
├── tests/                    # 单元/集成/泄漏回归测试
└── handoffs/                 # 每个任务的交接记录（T0X.md）
```

## 3. 市场数据（只读，禁止修改）

| 数据 | 路径 | 说明 |
|---|---|---|
| qlib bin 日频行情 | `investment-qlib/data/source/qlib_bin/` | 6182 只、6532 个交易日（2000-01-04~2026-12-16）；10 字段：open/high/low/close/volume/amount/factor/vwap/adjclose/change |
| 指数 | 同上 `features/sh000300` 等 | HS300/中证500/中证1000/中证800/SZ399300 自 2005-01-04；`SH000985` 到 2026-07-06 |
| ST 点阵日历 | `investment-qlib/data/source/st_info/` | 2016-08-09 起；`st_calendar.parquet` + `st_daily_snapshots.parquet` |
| 行业/上市日期 | `investment-qlib/data/cache/stock_basic.csv` | 静态快照（2026-08），110 个行业；非 PIT 行业历史；无 `delist_date` |
| 旧静态池 | 已删除 | `my_base_pool.txt` / `my_trend_pool.txt` 已删，禁止再用；必须从 `all.txt` + ST 日历重建日度 PIT universe |

**正式样本窗口**：`2016-08-09 ~ 2026-12-16`（约 10.3 年）。2000–2016 缺 PIT ST 状态，只能做预热/sanity，不能进正式回测。

**数据缺口**：PIT 行业历史、`daily_basic`（市值/流通股本/换手率/估值）缺失；v1 用静态行业 + 相关性聚类/PCA 兜底，用 `log(amount)`、Amihud、量比做规模/流动性代理。详见 `docs/data_audit.md`。

## 4. 快速上手（给 agent）

1. 读 `docs/failure_postmortem.md`（教训）、`docs/strategy_design.md`（设计）、`CONTRACTS.md`（接口）。
2. 在 `STATUS.md` 找到你的任务，读对应 `tasks/T0X_*.md`。
3. 只改你负责的模块目录 + 你的 `handoffs/T0X.md` + `STATUS.md` 对应行。
4. 完成后跑任务卡里的验收命令，写交接记录，更新状态为 `review`。
5. **不要 commit / push**，除非用户或 orchestra 明确要求。

## 5. 硬件与运行约束（硬约束）

- 机器：MacBook Air M2，8 核（4P+4E），16GB 统一内存，256GB SSD；`AGENTS.md` 记录可用磁盘曾只剩 6–7GB（当前约 30GB，但按最坏情况预算）。
- Python：`/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python`
- qlib 一律 `kernels=1`、`joblib_backend="threading"`；LightGBM `n_jobs=1`；禁止多进程/多并发。
- 禁止把全市场宽特征面板落盘；特征按年/块流式计算，`float32`；临时文件用完即删；日志轮转。
- 新产物只写 `rart-ml/artifacts/<area>/`；单文件尽量 <100MB；不堆 checkpoint。

## 6. 一句话策略

不赌短期动量延续：用**市场状态控制总仓位**，用**规则定义中期趋势 + 短期回调/突破候选**，用**元标签模型只做二次确认与排序**，用**6–8 只分散组合 + 移动止损 + 分层熔断**控制风险；先证明单因子有干净 IC，再谈模型与上线。任何一关不过就不上线。
