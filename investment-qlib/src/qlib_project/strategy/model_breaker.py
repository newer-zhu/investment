"""模型失效熔断 (model breaker): 判断选股模型"最近还赚不赚钱", 不赚钱就暂停新买入。

## 为什么不用 RankIC

2026-08 实测: 滚动 20 日 RankIC 高达 +0.166, 而同期 6 笔交易胜率 50%、均值 -5.6%
(含一笔 -22%)。IC 衡量的是"全池排序相关性", 策略只买最顶部 3 只 —— 中段排得好
不代表顶部 3 只好。IC 与实盘盈亏在 7-8 月完全背离。

## 三种候选指标在 2026 全年的实测(月度均值, 单位: 6 日前瞻收益率)

    | 月份 | RankIC(滚动20) | 模型原始top3 | 过门后实际top3 |
    |------|---------------|-------------|---------------|
    | 7月  | +0.050        | +1.3%       | **-1.7%**     |
    | 8月  | +0.117        | +7.0%       | +1.8%         |
    | 10月 | +0.041        | +3.1%       | **-2.8%**     |
    | 11月 | +0.003        | +0.2%       | **-2.4%**     |

前两者在 7-8 月(实际亏钱的月份)全是正的, 只有"过门后实际 top3"在 7 月下旬就转负。
根因: 六道过滤门会把模型的 top3 大量换成 rank 4-8 的次优票
(2026-12-16 已重设买入门: 只留 涨停 + bias_20d, 见 TREND_RULES["buy_gates"] 与
 readme "过滤门重设"; 以下 7-11 月的对照是旧六道门口径的历史记录)
(全样本实测 top1-3 平均 +8.34%, top4-10 只 +0.49%),
所以熔断必须测"过门后真正会买的票", 而不是模型原始排名。

## 口径

- 选票: 复用 trend_strategy._apply_filter_rules(与生产同一套门, 零漂移)
- 收益: close[t+LAG] / close[t+1] - 1 (t+1 收盘买、t+LAG 收盘卖, 与实盘时序一致)
- 无前视: 截至 asof, 只有 t <= asof-LAG 的信号才有完整收益, 故窗口右端 = asof-LAG

## 口径局限(必须知道)

本指标测的是"过去 20 个交易日按策略买平均赚多少", 它是滞后确认、不是预测。
2026 全年 219 个决策日里, 它是负值的有 74 天(34%), 即熔断会频繁开合 ——
它是"刹车", 不是"方向盘"。真正的病根在过滤门换票(见上), 熔断只是止血。
"""
from __future__ import annotations

import pandas as pd
import numpy as np

from qlib_project.constants import (
    TREND_RULES, TREND_SIGNAL_FILE, DATA_PATH,
)
from qlib_project.strategy.trend_strategy import _apply_filter_rules, _ensure_qlib_init

_FIELDS = [
    "$close / Mean($close, 5) - 1",
    "$close / Mean($close, 20) - 1",
    "$close",
    "$amount / Mean($amount, 5)",
    "($close / Ref($close, 1)) * (Ref($factor, 1) / $factor) - 1",
]
_NAMES = ["bias_5d", "bias_20d", "close_price", "vol_ratio", "ret_real"]


def _load_features(instruments, start, end):
    """取特征 + 收盘价, 固定索引层级为 (datetime, instrument)。"""
    from qlib.data import D

    feats = D.features(instruments, _FIELDS, start_time=start, end_time=end)
    feats.index.names = ["_a", "_b"]
    if str(feats.index.get_level_values(0)[0]).startswith(("SH", "SZ", "BJ")):
        feats = feats.reorder_levels(["_b", "_a"])
    feats.index.names = ["datetime", "instrument"]
    feats.columns = _NAMES
    feats.index = feats.index.set_levels(pd.to_datetime(feats.index.levels[0]), level=0)
    return feats


def compute_model_breaker(asof_date, lookback=None, lag=None, topk=None,
                          signal_file=None, window_days=110):
    """计算截至 asof_date 的模型失效指标(无前视)。

    返回 dict:
      - metric:     最新滚动均值(最近 lookback 个交易日的 6 日前瞻收益均值);
                    负值 = 最近这些天按策略买是亏的
      - n_neg:      指标连续为负的交易日数(截至 asof)
      - triggered:  是否达到熔断条件(连续 n_neg >= breaker_days 且 metric < threshold)
      - n_days:     实际参与计算的决策日数(数据不足时会明显偏小)
      - error:      异常信息(None = 正常)
    """
    lookback = int(lookback if lookback is not None
                   else TREND_RULES.get("model_breaker_roll", 20))
    lag = int(lag if lag is not None else TREND_RULES.get("model_breaker_lag", 6))
    topk = int(topk if topk is not None else TREND_RULES.get("topk", 3))
    thr = float(TREND_RULES.get("model_breaker_threshold", 0.0))
    need_days = int(TREND_RULES.get("model_breaker_days", 5))
    sig_file = signal_file or TREND_SIGNAL_FILE

    out = {"metric": None, "n_neg": 0, "triggered": False,
           "n_days": 0, "error": None, "asof": str(pd.Timestamp(asof_date).date()),
           "gap_days": None, "stale": False}
    try:
        _ensure_qlib_init(str(DATA_PATH))
        sig = pd.read_pickle(sig_file)
        sig.index.names = ["datetime", "instrument"]
        sig = sig[sig.index.get_level_values("datetime")
                  <= pd.Timestamp(asof_date)]
        if sig.empty:
            out["error"] = "信号文件为空"
            return out

        insts = sorted(sig.index.get_level_values("instrument").unique())
        start = pd.Timestamp(asof_date) - pd.Timedelta(days=window_days)
        feats = _load_features(insts, start.strftime("%Y-%m-%d"),
                               pd.Timestamp(asof_date).strftime("%Y-%m-%d"))
        if feats.empty:
            out["error"] = "特征为空"
            return out

        close_w = feats["close_price"].unstack("instrument")
        cal = pd.DatetimeIndex(sorted(close_w.dropna(how="all").index))
        fwd = close_w.shift(-lag) / close_w.shift(-1) - 1.0
        scores_w = sig["score"].unstack("instrument")

        min_price = float(TREND_RULES.get("min_price", 1.0))
        vol_max = float(TREND_RULES.get("vol_ratio_max", 1.5))
        max_bias = TREND_RULES.get("buy_max_bias_20d")
        max_cum5 = TREND_RULES.get("buy_max_cum5")

        vals = {}
        for t in cal:
            s = scores_w.loc[t].dropna() if t in scores_w.index else pd.Series(dtype=float)
            if len(s) < 30:
                continue
            f = feats.loc[t]
            f = f.reindex(s.index) if isinstance(f, pd.DataFrame) else None
            if f is None or f.empty:
                continue
            combined = pd.DataFrame({"score": s}).join(f, how="inner")
            if combined.empty:
                continue
            if max_cum5 is not None:
                # 与生产路径一致: 开关打开时才补 cum5 列(近5个交易日累计涨幅)
                i = cal.searchsorted(t)
                if i < 5:
                    continue
                cum5 = close_w.iloc[i] / close_w.iloc[i - 5] - 1.0
                combined["cum5"] = cum5.reindex(combined.index)
            safe, _ = _apply_filter_rules(
                combined, topk=topk, min_price=min_price,
                vol_ratio_max=vol_max, max_bias_20d=max_bias, max_cum5=max_cum5)
            if safe.empty:
                continue
            picks = list(safe.index)
            fw = fwd.loc[t].reindex(picks).dropna() if t in fwd.index else pd.Series(dtype=float)
            if fw.empty:
                continue   # 尾部几天没有完整收益(未来数据未到), 自动跳过 = 无前视
            vals[t] = float(fw.mean())

        if not vals:
            out["error"] = "无可用完整收益的决策日(数据不足)"
            return out

        ser = pd.Series(vals).sort_index()
        roll = ser.rolling(lookback, min_periods=lookback).mean().dropna()
        if roll.empty:
            out["n_days"] = len(ser)
            out["error"] = f"不足 {lookback} 个交易日"
            return out

        metric = float(roll.iloc[-1])
        # 连续为负天数: 从末尾往前数
        neg_mask = (roll < 0).values
        n_neg = 0
        for v in neg_mask[::-1]:
            if v:
                n_neg += 1
            else:
                break

        # 陈旧检测: 正常情况指标末端决策日 ≈ asof 往前 lag 个交易日(收益需 lag 日才成熟)。
        # 若信号库停更(闸门长期关闭、流水线没跑、pkl 被回滚), 末端会明显落后。
        # 必须显式暴露: 否则会把数月前的指标当成当前状态 —— 实测 2026-08-27 关闸时
        # 指标 +1.59%, 而 12-04 真实值 -3.18%, 陈旧正值会直接"误放行"。
        gap_days = int(np.sum(cal > roll.index[-1]))

        out.update({
            "metric": metric,
            "n_neg": n_neg,
            "triggered": bool(metric < thr and n_neg >= need_days),
            "n_days": len(ser),
            "last_date": str(roll.index[-1].date()),
            "gap_days": gap_days,
            "stale": bool(gap_days > lag + 3),
        })
        return out
    except Exception as e:  # 熔断是辅助判断, 绝不能因为它挂掉整条流水线
        out["error"] = f"{type(e).__name__}: {e}"
        return out


def format_breaker_line(res):
    """一行人类可读描述, 供日志/邮件使用。"""
    if res.get("error"):
        return f"⚪ 模型状态: 无法判定 ({res['error']})"
    m = res["metric"]
    n = res["n_neg"]
    need = int(TREND_RULES.get("model_breaker_days", 5))
    head = "🔴" if res["triggered"] else ("🟡" if m < 0 else "🟢")
    if m >= 0:
        tail = "模型仍在赚钱区"
    elif n >= need:
        tail = f"已连续 {n} 个交易日在亏损区 → 达到熔断条件"
    else:
        tail = f"处于亏损区 {n}/{need} 日(未达熔断)"
    # 数据陈旧时必须显式警告: 陈旧正值会被误当成"模型已恢复/仍健康"
    if res.get("stale"):
        head = "🟠"
        tail += (f" ⚠️ 但信号库只到 {res.get('last_date')}"
                 f"(滞后 {res.get('gap_days')} 个交易日), 结论不可信")
    return (f"{head} 模型状态: 近 {TREND_RULES.get('model_breaker_roll', 20)} 日"
            f"按策略买入的平均 6 日收益 {m * 100:+.2f}%  | {tail}")
