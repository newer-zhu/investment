"""大盘 MA20 风控闸门 —— 回测 (backtest_trend) 与实盘 (predict_day / position_manager) 共用。

为什么需要滞回带:
    只用 `close >= MA20` 判定, 在均线附近会一天翻一次。2026-06 的实测日志里:
        06-02 跌破 → 暂停   06-03 重回 → 恢复
        06-08 跌破 → 暂停   06-16 重回 → 恢复
        06-29 跌破 → 暂停   06-30 重回 → 恢复
    每次"恢复"都会买满 3 只, 所以风控没挡住亏损, 只是把亏损换了个日期 (whipsaw)。

规则 (状态机):
    - 打开态: 收盘 < MA20 * (1 - buffer) 连续 confirm 天 → 关闭
    - 关闭态: 收盘 > MA20 * (1 + buffer) 连续 confirm 天 → 打开
    - 中间地带 (MA20 上下 buffer 内) 维持上一状态
    - buffer=0 且 confirm=1 时退化为 original 的 `close >= MA20`, 便于对照。

实盘怎么拿到"上一状态": 不落盘状态文件 (容易与回测漂移), 而是回放最近 lookback_days
的行情重算一遍。只要回放窗口 >> 状态收敛所需天数, 结果与回测完全一致。
"""

from __future__ import annotations

import numpy as np
import pandas as pd

INDEX_CODE = "SH000300"
GATE_LOOKBACK_DAYS = 250      # 实盘回放窗口(自然日), 约 170 个交易日, 足够让状态收敛


def compute_gate(close, ma20, buffer: float = 0.0, confirm: int = 1) -> pd.Series:
    """给定指数收盘价与 MA20 序列, 回放状态机, 返回 bool Series (True=闸门打开, 可买入)。

    初始状态为 True (与历史行为一致: 没有历史时默认放行, fail-open)。
    """
    close = pd.Series(close).astype(float)
    ma20 = pd.Series(ma20).astype(float)
    n = len(close)
    out = np.zeros(n, dtype=bool)

    buffer = max(float(buffer or 0.0), 0.0)
    confirm = max(int(confirm or 1), 1)

    ok = True
    streak = 0          # 当前"反向"信号连续天数
    for i in range(n):
        c, m = close.iloc[i], ma20.iloc[i]
        if not (np.isfinite(c) and np.isfinite(m)) or m <= 0:
            out[i] = ok          # 数据缺失: 保持上一状态, 不动 streak
            continue
        if ok:
            # 观察"是否该关": 收盘跌破下轨
            if c < m * (1.0 - buffer):
                streak += 1
                if streak >= confirm:
                    ok, streak = False, 0
            else:
                streak = 0
        else:
            # 观察"是否该开": 收盘站上上轨
            if c > m * (1.0 + buffer):
                streak += 1
                if streak >= confirm:
                    ok, streak = True, 0
            else:
                streak = 0
        out[i] = ok
    return pd.Series(out, index=close.index, dtype=bool)


def gate_series(start_time, end_time, buffer: float = 0.0, confirm: int = 1,
                index_code: str = INDEX_CODE) -> pd.DataFrame:
    """取 [start_time, end_time] 内每日的指数收盘/MA20/闸门状态。

    返回 DataFrame(index=日期, columns=[close, ma20, ok]); 数据为空时返回空表。
    注意: 需要自行保证 start_time 之前已有 20 个交易日用于算 MA20。
    """
    from qlib.data import D      # 延迟导入: 未 init qlib 时不至于在 import 期报错

    df = D.features([index_code], ["$close", "Mean($close, 20)"],
                    start_time=start_time, end_time=end_time)
    if df is None or df.empty:
        return pd.DataFrame(columns=["close", "ma20", "ok"])
    df = df.reset_index()
    dt_col = "datetime" if "datetime" in df.columns else df.columns[0]
    df = df.rename(columns={"$close": "close", "Mean($close, 20)": "ma20"})
    df["date"] = pd.to_datetime(df[dt_col]).dt.normalize()
    df = df[["date", "close", "ma20"]].dropna(subset=["close"]).reset_index(drop=True)
    df["ok"] = compute_gate(df["close"], df["ma20"], buffer=buffer, confirm=confirm).values
    return df.set_index("date")


def gate_on_date(asof_date, buffer: float = 0.0, confirm: int = 1,
                 lookback_days: int = GATE_LOOKBACK_DAYS,
                 index_code: str = INDEX_CODE):
    """实盘用: 回放最近 lookback_days 行情, 返回 (ok, close, ma20)。

    取不到数据时 fail-open → (True, None, None), 即"照常出信号, 不误停手"。
    """
    try:
        asof_ts = pd.Timestamp(asof_date).normalize()
        ser = gate_series(asof_ts - pd.Timedelta(days=lookback_days), asof_ts,
                          buffer=buffer, confirm=confirm, index_code=index_code)
        if ser.empty:
            return True, None, None
        row = ser.iloc[-1]
        close, ma20 = float(row["close"]), float(row["ma20"])
        if not (np.isfinite(close) and np.isfinite(ma20)):
            return True, None, None
        return bool(row["ok"]), close, ma20
    except Exception as e:                       # 数据缺失/qlib 未初始化: 不中断主流程
        print(f"⚠️ 大盘闸门判定失败 (按健康处理): {e}")
        return True, None, None
