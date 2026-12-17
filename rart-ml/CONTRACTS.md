# 跨模块契约（v1）

> 修改本文件必须由 orchestra 执行；agent 在 `handoffs/T0X.md` 提 `PROPOSAL:`。

## 1. 路径

```text
REPO_ROOT      = /Users/zhuhongduo/Code/investment
RAW_DATA       = REPO_ROOT/investment-qlib/data/source/qlib_bin
ST_DATA        = REPO_ROOT/investment-qlib/data/source/st_info
STOCK_BASIC    = REPO_ROOT/investment-qlib/data/cache/stock_basic.csv
SHARED_ROOT    = REPO_ROOT/rart-ml
SRC_ROOT       = REPO_ROOT/rart-ml/src
ARTIFACTS_ROOT = REPO_ROOT/rart-ml/artifacts
```

- 市场数据只读；派生数据只写 `ARTIFACTS_ROOT/<area>/`。
- Python 包：`rart_ml`（`PYTHONPATH=SRC_ROOT`）；配置：`rart-ml/configs/*.yaml`；密钥：`.env` / `config.ini`，不进配置/仓库。

## 2. 时间与代码口径

- 交易日 `trade_date`：`YYYY-MM-DD`，来自 `RAW_DATA/calendars/day.txt`。
- 决策时点：T 日收盘后；执行：T+1 日收盘（base）或 T+1 VWAP（敏感性）；持有期按交易日计。
- 标的代码：qlib 风格大写 `SH600000` / `SZ000001`；Tushare `600000.SH` 需显式转换。
- 正式样本：`2016-08-09 ~ 2026-12-16`；dev `2016-08-09~2022-12-31`；valid `2023-01-01~2024-12-31`；holdout `2025-01-01~2026-12-16`。
- 收益用复权价；真实价 = `close / factor`；指数用 `adjclose` 或 `close/factor`；涨跌停/整手/价格门槛用真实价。

## 3. 标准表结构

### 3.1 `artifacts/universe/daily_universe.parquet`（T01）

| 列 | 类型 | 说明 |
|---|---|---|
| date | date | 交易日 |
| instrument | str | `SH600000` |
| in_universe | bool | 当日合格池（主板非ST、上市≥250日、非停牌、流动性前60%、真实价3–50） |
| is_st | bool | PIT ST（含退市整理） |
| is_suspended | bool | 停牌/无成交（close NaN） |
| is_limit_up / is_limit_down | bool | 真实价涨跌停（主板10%/ST5%/新股规则） |
| is_one_word_board | bool | 一字板（open≈high≈low≈close 且涨幅>5%） |
| list_days | int | 截至当日上市交易日数 |
| amount_20d | float | 20日均成交额（原始单位，见 data_audit） |
| real_close | float | `close/factor` |
| adv_rank | float | 20日均额截面分位（0–1） |
| cluster_id | int | 相关性/行业簇（T01 可先填静态行业 id，T02 可更新） |

### 3.2 `artifacts/regime/regime_daily.parquet`（T03）

`date, regime_score_raw, regime_score, exposure_target, hs300_close, hs300_ma20, hs300_ma60, hs300_ret60, breadth_ma60, hs300_vol20, vol_multiplier, drawdown_120, risk_off_flag`

- `exposure_target ∈ [0,1]`；`regime_score` 为 5 日 EMA 后的状态分；`risk_off_flag` 为回撤>10% 标记。

### 3.3 `artifacts/events/trend_candidates_dev_valid.parquet`（T03/T02）

一行 = 一个候选事件（T 日决策）。至少包含：

`date, instrument, entry_date, exit_date, entry_price, real_close, close, atr20, pullback_flag, breakout_flag, label_barrier, label_ret_15d, label_excess_15d, barrier_upper, barrier_lower, event_weight, split, f_<feature_name>...`

- `label_*` 只用于训练/评估，不得进入 `f_*`；`f_*` 为预处理后的特征（rank/中性化后）。
- `split` ∈ `dev/valid`；本文件**只含 dev/valid**；holdout 候选/标签由 T08 在解锁后生成，T04/T06 不得读取。
- 候选不足 10 只的周保留空表/标记，不得放宽规则硬凑。

### 3.4 `artifacts/model/predictions_oos.parquet`（T04）

`date, instrument, p_raw, p_calibrated, model_vintage, fold, split`

- 只包含 dev/valid 的 OOS 预测；holdout 预测由 T08 在解锁后生成。
- 另交 `model_card.md`、`calibration.json`、`feature_importance.csv`、`auc_by_fold.csv`。

### 3.5 `artifacts/signals/target_portfolio.parquet`（T05）

`date, instrument, target_weight, p_calibrated, action, reason, cluster_id, exposure, rank`

- `action` ∈ `buy/hold/sell/cash`；`target_weight` 为占净值比例（含现金缓冲后 ≤1）；权重合计 ≤1；按 100 股整手取整由 T05 处理并记录 `shares`（可选列）。
- 另交 `portfolio_report.md`（换手、行业/簇分布、持仓数、现金比例）。

### 3.6 `artifacts/backtest/`（T06）

- `equity.parquet`: `date, nav, benchmark_hs300, benchmark_ew, exposure, cash, n_positions, drawdown`
- `trades.parquet`: `entry_date, exit_date, instrument, entry_price, exit_price, shares, weight, gross_return, net_return, exit_reason, holding_days, cost`
- `summary.json`: 年化收益/超额/Sharpe/Sortino/MDD/Calmar/换手/胜率/PF/暴露/β/α 等
- `benchmark_comparison.md`, `cost_sensitivity.md`, `parameter_neighborhood.md`, `bootstrap_dsr.md`, `run_manifest.json`（代码版本、配置哈希、数据末日、随机种子、试验次数）。

### 3.7 `artifacts/reports/`（T08）

`acceptance_report.md`、`leakage_audit.md`、`holdout_report.md`、`go_no_go.json`。

## 4. 模块 API 契约（命名约定，不限定内部实现）

| 模块 | 入口（建议） | 输入 → 输出 |
|---|---|---|
| data | `rart_ml.data.universe.build_daily_universe(start, end)` | 日期 → `daily_universe` |
| data | `rart_ml.data.tradability.compute_tradability(df)` | 行情 → 标志列 |
| features | `rart_ml.features.pipeline.compute_features(universe, start, end, names)` | universe/日期 → 特征 DataFrame（流式/分块） |
| labels | `rart_ml.labels.triple_barrier.build_labels(events, ...)` | 候选事件 → 标签 + 权重 |
| regime | `rart_ml.regime.market_state.compute_regime(start, end)` | 日期 → `regime_daily` |
| candidates | `rart_ml.candidates.trend.generate_candidates(date, universe, features)` | 当日数据 → 候选 |
| model | `rart_ml.model.meta_label.fit_predict(events, config)` | 事件表 → `predictions_oos` + model card |
| portfolio | `rart_ml.portfolio.construction.build_portfolio(signals, regime, holdings)` | 信号/状态/持仓 → `target_portfolio` |
| backtest | `rart_ml.backtest.engine.run_backtest(targets, prices, config)` | 目标组合/行情 → equity/trades/summary |
| risk | `rart_ml.risk.stops.apply_exits(...)` / `drawdown_ladder(...)` / `model_health(...)` | 持仓/净值/信号 → 风控动作 |
| ops | `rart_ml.ops.pipeline.run_daily(date)` / `shadow` | 日期 → 信号/日志/对账 |

## 5. 配置键（`configs/base.yaml` 必备）

```yaml
universe: {min_list_days: 250, min_adv_rank: 0.40, real_price_min: 3.0, real_price_max: 50.0}
regime: {ma_short: 20, ma_long: 60, breadth_min: 0.45, target_vol: 0.12, vol_floor: 0.3, dd_cap: 0.10}
candidates: {ma_short: 20, ma_long: 60, ma_trend: 120, max_bias20: 0.20, max_dist_high: 0.20, breakout_vol_ratio: 1.5}
label: {horizon: 15, upper_atr: 2.0, lower_atr: 1.5, cost_roundtrip: 0.003}
model: {retrain_freq: quarterly, min_train_years: 3, ensemble_vintages: 3, p_threshold: 0.55, max_depth: 3, num_leaves: 8}
portfolio: {max_positions: 8, max_weight: 0.15, max_cluster_weight: 0.25, replace_margin: 0.05, cash_buffer: 0.03}
costs: {commission_one_way: 0.0003, stamp_sell: 0.0005, slippage_one_way: 0.0007, roundtrip_base: 0.0030, roundtrip_stress: 0.0050}
backtest: {execution: next_close, holdout_start: "2025-01-01", purge_days: 20, embargo_days: 5}
```

- 具体数值可在验证集上校准，但改动必须记录在 `handoffs` 与 `run_manifest`；holdout 不得参与。

## 6. 泄漏五关（所有特征/模型改动必须跑）

1. 特征表达式 lint：禁止负向 `Ref`（标签表达式白名单）。
2. 最后一日（2026-12-16）全池特征非 NaN。
3. 截断到 T 重训 vs 全量重训预测一致（差异在容差内）。
4. 实盘信息集重放：只提供 `<=T` 数据时，信号与回测一致。
5. IC/R² 量级 sanity：稳定 >0.15 的短周期 RankIC 视为泄漏警报；z-score 标签下 valid RMSE 必须显著优于 1.0。

## 7. 产物 manifest（每个 artifacts 目录必备 `manifest.json`）

```json
{
  "created_at": "ISO8601",
  "code_version": "git commit or working tree hash",
  "config_hash": "sha256",
  "data_max_date": "2026-12-16",
  "rows": 0,
  "notes": ""
}
```
