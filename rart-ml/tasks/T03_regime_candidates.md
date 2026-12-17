# T03 — 市场状态 + 趋势候选

- 负责人：信号规则工程师
- 依赖：T02（特征/标签函数）、T01（universe）
- 负责目录：`rart-ml/src/rart_ml/regime/`、`rart-ml/src/rart_ml/candidates/`、`tests/test_regime_*.py`、`tests/test_candidates_*.py`
- 产物目录：`rart-ml/artifacts/regime/`、`rart-ml/artifacts/events/`
- 必读：`docs/strategy_design.md` §3-L1/L2、`CONTRACTS.md` §3.2/§3.3

## 目标

实现 L1 市场状态（HS300 趋势 + 广度 + 波动率目标 → 总仓位）与 L2 趋势候选规则（中期趋势 + 短期回调/突破），并生成候选事件表（含 T02 标签）供 T04 训练。

## 交付物

1. `regime/market_state.py`：`compute_regime(start, end)` → `artifacts/regime/regime_daily.parquet`（§3.2 字段）。
2. `candidates/trend.py`：`generate_candidates(date, universe, features)`，严格按 L2 规则；返回候选 + `pullback_flag/breakout_flag` + 特征列。
3. `artifacts/events/trend_candidates_dev_valid.parquet`：仅 dev+valid（2016-08-09~2024-12-31），含 T02 标签/权重/`split`，供 T04；**不得落盘 holdout 标签**。
4. `artifacts/events/candidate_stats.md`：每周候选数分布、行业/簇分布、pullback/breakout 占比、按 regime 分布、被各过滤条件淘汰的数量。
5. 测试：规则边界（bias20=20%、距高点=-20%、涨停/停牌/一字板）、无前视、候选数统计。

## L1 规则（v1）

- HS300 用 `adjclose` 或 `close/factor`；四信号：`close>MA60`、`MA20>MA60`、`breadth_ma60>0.45`、`ret_60>0`；`R=mean`；5 日 EMA。
- `vol_multiplier = clip(target_vol / HS300_20d_vol, 0.3, 1.0)`，`target_vol=0.12`（v1；可配置 0.12–0.15）。
- `drawdown_120 > 10%` → `exposure *= 0.5`；`R<0.25` → `exposure=0`；无杠杆。
- 周度更新 exposure；状态变化 >0.2 才调仓（具体调仓日与 T05/T06 对齐）。

## L2 规则（v1）

- universe：T01 `in_universe=True`（主板非ST、上市≥250日、非停牌、流动性前60%、真实价3–50）。
- 中期趋势：`close>MA60`、`MA60>MA120`、`ret_120>0`、`dist_high_120 >= -20%`。
- 不追高：`bias20 < 20%`、`ret_5d` 不在全市场前 10%、近 5 日无 ≥2 连续涨停。
- 入场：回踩（近 3 日 low ≤ MA20×1.02 且 close ≥ MA20×0.98 且 close>MA60）或突破（close > 前 60 日最高价（不含当日）且 volume > 20 日均量×1.5）。
- 质量：`vol_20` < 全市场 80 分位；执行日非涨停/一字板/停牌。
- 目标 30–100 只/周；不足 10 只不放宽标准，持币。
- 候选生成时使用 T 日收盘及之前数据；T+1 入场只用于标签/回测，不进入规则。

## 验收标准

- 候选表无重复 `(date, instrument)`；无未来数据；最后一日（2026-12-16）候选规则可运行（若当日无候选则输出空表 + 原因）。
- 候选数分布合理（不能长期 0 或 >300/周）；`candidate_stats.md` 有按年/按 regime 统计。
- 回踩/突破两类均有样本；涨停/停牌/一字板被正确剔除。
- 与 T02 标签对齐：`entry_date = next_trading_day(T)`；`exit_date` 为 15 个交易日后（或障碍触发日）。
- holdout 标签未写入 dev/valid 事件表。
- 内存峰值 <2GB；事件表 <50MB。

## 非目标

- 不训练模型、不做组合/回测；不调阈值追收益。
- 不使用旧趋势池/旧信号。
