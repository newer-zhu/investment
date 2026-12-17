# T02 — 特征与标签

- 负责人：特征与标签工程师
- 依赖：T01
- 负责目录：`rart-ml/src/rart_ml/features/`、`rart-ml/src/rart_ml/labels/`、`rart-ml/tests/test_features_*.py`、`tests/test_labels_*.py`
- 产物目录：`rart-ml/artifacts/reports/`（因子 IC、特征字典、泄漏检查）
- 必读：`docs/strategy_design.md` §2/§3-L3、`CONTRACTS.md` §3.3/§6、`docs/data_audit.md`

## 目标

实现 12–14 个正交、截面标准化/中性化的特征，以及 15 日三重障碍标签与唯一性权重；用单因子 IC/分层证据决定哪些特征进入模型。**没有单因子证据就不进入 T04。**

## 交付物

1. `features/definitions.py`：特征名、公式说明、经济符号（+1/-1）、所需窗口、分组。
2. `features/pipeline.py`：`compute_features(universe, start, end, names)`，按年/块流式，`float32`，不落全市场宽面板。
3. `features/preprocess.py`：winsorize（阈值只在训练集拟合）、每日截面 rank 到 [-1,1]、对 `log(amount)`/β/波动/行业（或相关性簇/PCA）中性化、缺失中位数 + 缺失标记。
4. `features/clustering.py`：相关性聚类，|ρ|<0.7 每组留一个；输出 `feature_clusters.json`。
5. `labels/triple_barrier.py`：T 收盘决策、T+1 收盘入场、15 日、上轨 +2.0×ATR20 / 下轨 -1.5×ATR20、先触规则、到期扣费后正负；同日双触按下轨；输出 `label_barrier`、`label_ret_15d`、`label_excess_15d`、`barrier_upper/lower`、`entry_date/exit_date`。
6. `labels/uniqueness.py`：同股票重叠事件的 average uniqueness 权重。
7. `artifacts/reports/factor_ic_report.md/.csv`：每个特征在 dev/valid 的 RankIC、ICIR、五分位收益、单调性、换手、衰减（5/10/20/40 日）、子区间符号稳定性。
8. `artifacts/reports/feature_dictionary.md`：最终 12–14 个特征 + 公式 + 符号 + 窗口 + 预处理。
9. `artifacts/reports/leakage_checks.md`：泄漏五关结果。
10. 测试：负向 Ref lint、最后一日非 NaN、截断重训一致、标签无前视。

## 特征候选（按 5 组，最终筛选 12–14 个）

- **趋势质量**：`resid_mom_60`、`resid_mom_120`（跳过最近 5 日，减 HS300 同期收益，除 60/120 日波动）、`trend_efficiency_60`（60 日对数价格回归 R² × 斜率符号 / 波动）、`ma_structure`（MA20/MA60-1 + MA60/MA120-1）、`dist_high_120`（close/max(high,120)-1）。
- **回调入场**：`ret_5d`（预期负号）、`bias20`（close/MA20-1）、`pullback_flag`、`breakout_flag`。
- **量价确认**：`volume_up_down_ratio_20`、`obv_slope_20`、`vol_contraction`（vol5/vol20）。
- **风险/流动性**：`vol_20`、`downside_vol_20`、`beta_60`、`resid_vol_60`、`log_amount_20`、`amihud_20`（mean(|ret|/amount)）。
- **市场/事件**：`regime_score`、`hs300_above_ma60`、`breadth_ma60`、`index_vol_pct`、`limit_up_count_20`、`gap_vol_20`、`suspension_days_20`。

> 所有特征只用 `<= T` 数据；禁止负向 `Ref`（标签除外）；`amount` 单位未统一前，`amihud`/`log_amount` 只用截面 rank 或先做单位核对。

## 验收标准

- 单因子：至少 4 个因子在 valid 上 `|RankIC| ≥ 0.02`（目标 0.02–0.03）、`ICIR ≥ 0.3`、五分位单调、符号在 ≥2 个子区间稳定；复合因子 RankIC 0.03–0.05。
- 泄漏五关全部通过（见 `CONTRACTS.md` §6）；最后一日全池非 NaN。
- 预处理无前视：winsorize 阈值只来自训练集；中性化只用当日截面信息。
- 内存峰值 <2GB；不产生 >100MB 中间文件；运行时间可控（2016–2026 特征 IC 扫描 <20 分钟，可分块/缓存）。
- 未过线：写报告并停止，不把特征交给 T04。

## 非目标

- 不训练模型、不生成候选、不做组合/回测。
- 不读取 holdout 2025–2026 的标签做筛选；IC 报告只展示 dev/valid。
