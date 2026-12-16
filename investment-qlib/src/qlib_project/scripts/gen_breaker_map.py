"""生成回测用的"逐日熔断触发表" (无前视)。

## 为什么要有这个脚本

`backtest_trend.py --model-breaker-map` 需要一张 `{日期: 是否触发熔断}` 的表。
这张表必须在回测**之外**生成, 原因有二:

1. 回测里逐日重算熔断指标, 每天都要取 110 天特征窗口 → 222 天就是 222 次重查,
   比一次算完再查表慢两个数量级;
2. 更重要的是**口径单一**: 表由本脚本按生产 `model_breaker.compute_model_breaker`
   同一套规则生成, 回测只查表不做二次计算。若回测自己再实现一遍过滤门,
   就一定会和实盘漂移 —— 熔断测的就不再是"生产逻辑"。

## 口径 (与 compute_model_breaker 严格一致)

- 选票: `_apply_filter_rules` (买入门由 TREND_RULES["buy_gates"] 控制; 2026-12-16 起为 涨停 + bias_20d)
- 收益: `close[t+lag] / close[t+1] - 1`, lag=model_breaker_lag (默认 6)
- 指标: 最近 roll=model_breaker_roll (默认 20) 个**决策日**的均值
- 触发: metric < threshold (默认 0) 且 连续为负决策日数 >= model_breaker_days (默认 5)

## 无前视的关键

`close[t+lag]` 在 t 当天是不存在的。故判定 asof 日状态时, 只允许使用
`t <= asof - lag 个交易日` 的决策日。本脚本按交易日历回退 lag 个位置后截断,
而不是简单地取"最后一个非空值" —— 后者会偷偷用上未来价格。

## 用法

    python -m qlib_project.scripts.gen_breaker_map --start 2026-01-05 --end 2026-12-03
    python -m qlib_project.scripts.gen_breaker_map --start 2025-01-02 --end 2025-12-31 \
        --out data/models/trend/breaker_maps/brk_map_2025.json

默认输出到 `data/models/trend/breaker_maps/brk_map_<start>_<end>.json`。
生成后即可:
    python -m qlib_project.backtest.backtest_trend --start ... --end ... \
        --model-breaker-map <该 json> --out-prefix /tmp/bt_brk
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

DEFAULT_OUT_DIR = Path(__file__).resolve().parents[3] / "data" / "models" / "trend" / "breaker_maps"


def build(start: str, end: str, out_path: Path, warmup_days: int = 150) -> dict:
    """生成 [start, end] 内每个交易日的熔断状态并写盘, 返回汇总信息。"""
    from qlib_project.constants import TREND_RULES, TREND_SIGNAL_FILE, DATA_PATH
    from qlib_project.strategy.trend_strategy import _apply_filter_rules, _ensure_qlib_init
    from qlib_project.strategy.model_breaker import _load_features

    lookback = int(TREND_RULES.get("model_breaker_roll", 20))
    lag = int(TREND_RULES.get("model_breaker_lag", 6))
    need = int(TREND_RULES.get("model_breaker_days", 5))
    topk = int(TREND_RULES.get("topk", 3))
    thr = float(TREND_RULES.get("model_breaker_threshold", 0.0))

    _ensure_qlib_init(str(DATA_PATH))
    sig = pd.read_pickle(TREND_SIGNAL_FILE)
    sig.index.names = ["datetime", "instrument"]
    sig = sig[sig.index.get_level_values("datetime") <= pd.Timestamp(end)]
    if sig.empty:
        raise SystemExit(f"信号库为空或起始日期晚于 {end}, 无法生成触发表")
    insts = sorted(sig.index.get_level_values("instrument").unique())

    # warmup: 指标要凑满 lookback 个决策日, 且收益需 lag 日才成熟 → 往前多取一段
    f_start = (pd.Timestamp(start) - pd.Timedelta(days=warmup_days)).strftime("%Y-%m-%d")
    feats = _load_features(insts, f_start, end)
    close_w = feats["close_price"].unstack("instrument")
    cal = pd.DatetimeIndex(sorted(close_w.dropna(how="all").index))
    fwd = close_w.shift(-lag) / close_w.shift(-1) - 1.0
    scores_w = sig["score"].unstack("instrument")

    min_price = float(TREND_RULES.get("min_price", 1.0))
    vol_max = float(TREND_RULES.get("vol_ratio_max", 1.5))
    max_bias = TREND_RULES.get("buy_max_bias_20d")
    max_cum5 = TREND_RULES.get("buy_max_cum5")

    # 逐个决策日: 过门后的 topk 实际组合, 其 lag 日前瞻收益均值
    vals = {}
    for t in cal:
        s = scores_w.loc[t].dropna() if t in scores_w.index else pd.Series(dtype=float)
        if len(s) < 30:
            continue
        f = feats.loc[t]
        combined = pd.DataFrame({"score": s}).join(f, how="inner")
        if combined.empty:
            continue
        safe, _ = _apply_filter_rules(
            combined, topk=topk, min_price=min_price,
            vol_ratio_max=vol_max, max_bias_20d=max_bias, max_cum5=max_cum5)
        if safe.empty:
            continue
        fw = fwd.loc[t].reindex(list(safe.index)).dropna() if t in fwd.index else pd.Series(dtype=float)
        if fw.empty:
            continue          # 尾部无完整收益 → 跳过 = 无前视
        vals[t] = float(fw.mean())

    if not vals:
        raise SystemExit("没有任何决策日拿到完整的 lag 日收益, 检查数据区间是否过短")

    ser = pd.Series(vals).sort_index()
    roll = ser.rolling(lookback, min_periods=lookback).mean().dropna()
    if roll.empty:
        raise SystemExit(f"决策日不足 {lookback} 个, 无法计算滚动指标")

    cal_pos = {d: i for i, d in enumerate(cal)}
    recs = []
    for asof in cal:
        if asof < pd.Timestamp(start) or asof > pd.Timestamp(end):
            continue
        i = cal_pos[asof]
        cut_pos = i - lag                      # 无前视: 只回退 lag 个交易日
        known = roll[roll.index <= cal[cut_pos]] if cut_pos >= 0 else roll.iloc[0:0]
        if known.empty:
            recs.append({"date": asof.strftime("%Y-%m-%d"), "triggered": False,
                         "metric": None, "n_neg": 0, "known_to": None})
            continue
        metric = float(known.iloc[-1])
        n_neg = 0
        for v in (known < 0).values[::-1]:
            if v:
                n_neg += 1
            else:
                break
        recs.append({"date": asof.strftime("%Y-%m-%d"),
                     "triggered": bool(metric < thr and n_neg >= need),
                     "metric": metric, "n_neg": int(n_neg),
                     "known_to": str(known.index[-1].date())})

    payload = {"start": start, "end": end, "lag": lag, "roll": lookback,
               "need": need, "threshold": thr, "days": recs,
               "generated_at": pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S"),
               "signal_file": str(TREND_SIGNAL_FILE)}
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=1)

    n_trig = sum(1 for r in recs if r["triggered"])
    return {"days": len(recs), "triggered": n_trig, "out": str(out_path),
            "decision_days": len(ser)}


def main():
    ap = argparse.ArgumentParser(description="生成回测用的逐日熔断触发表(无前视)")
    ap.add_argument("--start", required=True, help="回测起始日 YYYY-MM-DD")
    ap.add_argument("--end", required=True, help="回测结束日 YYYY-MM-DD")
    ap.add_argument("--out", default=None, help="输出 json 路径(默认 data/models/trend/breaker_maps/)")
    args = ap.parse_args()

    out = Path(args.out) if args.out else DEFAULT_OUT_DIR / f"brk_map_{args.start}_{args.end}.json"
    r = build(args.start, args.end, out)
    print(f"[{args.start}~{args.end}] 交易日 {r['days']}  "
          f"熔断 {r['triggered']} 天 ({r['triggered'] / max(r['days'], 1):.1%})  "
          f"决策日样本 {r['decision_days']} → {r['out']}")


if __name__ == "__main__":
    main()
