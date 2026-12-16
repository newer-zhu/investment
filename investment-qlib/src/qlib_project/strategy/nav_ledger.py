"""实盘净值账本: 从成交记录重建每日现金 / 持仓市值 / 净值。

为什么需要"重建"而不是直接记净值:
    trend_positions.json 只有成交价、股数、平仓记录, **没有现金余额**。
    现金必须由成交流水反推, 否则净值曲线没有起点。

反推口径 (与回测 backtest_trend 的 open_cost / close_cost 一致):
    买入: cash -= shares × price × (1 + open_cost)
    卖出: cash += shares × price × (1 - close_cost)
    净值 = cash + Σ(持仓股数 × 当日真实收盘价)

价格口径:
    用 $close / $factor 还原**真实价**, 与 entry_price (真实现金价) 同口径。
    回测内部用复权价 $close 是"账户收益率"口径, 两者只在持有期恰好除权时
    才出现差异, 且只影响一天。账本要能和你的成本价对照, 所以用真实价。

幂等:
    write_nav 按 date 去重、后写覆盖先写。重复跑 --backfill 不会产生重复行。
"""
import json

import pandas as pd

from qlib_project.constants import TREND_POSITIONS_FILE


NAV_COLUMNS = [
    "date",              # 交易日
    "cash",              # 现金余额
    "market_value",      # 持仓市值
    "nav",               # 净值 = cash + market_value
    "positions",         # 持仓只数
    "cum_realized_pnl",  # 累计已实现盈亏(不含费)
]


def _load_state():
    if not TREND_POSITIONS_FILE.exists():
        return {}
    try:
        return json.loads(TREND_POSITIONS_FILE.read_text(encoding="utf-8")) or {}
    except Exception:
        return {}


def _events_from_state(state, open_cost=0.0005, close_cost=0.001):
    """把 holdings + closed 摊平成按日期排序的现金流事件。

    closed 里每条都带 entry_date/entry_price/shares 与 exit_date/exit_price,
    所以历史买卖可以从平仓记录完整复原; holdings 只有当前未平仓的买入端。
    partial=True 的记录 (减仓) 也只影响它自己那部分股数, 不影响剩余底仓的买入事件
    —— 底仓的买入事件由 holdings 或后续 closed 记录各自携带, 不会重复。

    返回 [{"date","code","side","shares","price","fee"}] , side ∈ {"buy","sell"}。
    """
    events = []
    for c in state.get("closed", []):
        sh = c.get("shares")
        if not sh:
            continue
        try:
            sh = int(sh)
            buy_px = float(c["entry_price"])
            sell_px = float(c["exit_price"])
            d_buy = str(c["entry_date"])
            d_sell = str(c["exit_date"])
        except (KeyError, TypeError, ValueError):
            continue
        code = str(c["code"]).upper()
        events.append({"date": d_buy, "code": code, "side": "buy", "shares": sh,
                       "price": buy_px, "fee": round(buy_px * sh * open_cost, 2)})
        events.append({"date": d_sell, "code": code, "side": "sell", "shares": sh,
                       "price": sell_px, "fee": round(sell_px * sh * close_cost, 2)})

    for h in state.get("holdings", []):
        try:
            sh = int(h["shares"])
            px = float(h["entry_price"])
            d = str(h["entry_date"])
        except (KeyError, TypeError, ValueError):
            continue
        events.append({"date": d, "code": str(h["code"]).upper(), "side": "buy",
                       "shares": sh, "price": px,
                       "fee": round(px * sh * open_cost, 2)})

    events.sort(key=lambda e: (e["date"], 0 if e["side"] == "buy" else 1))
    return events


def _price_panel(codes, start, end):
    """一次取全区间真实收盘价, 返回 DataFrame(index=date_str, columns=code)。

    停牌日用前值填充 (停牌期间市值按停牌前价计), 首个有效价之前保持 NaN。
    """
    if not codes:
        return pd.DataFrame()
    from qlib.data import D

    df = D.features(sorted(set(codes)), ["$close / $factor"],
                    start_time=start, end_time=end)
    if df is None or df.empty:
        return pd.DataFrame()

    px = df.iloc[:, 0].unstack(level=0)
    px.index = pd.to_datetime(px.index).strftime("%Y-%m-%d")
    px.columns = [str(c).upper() for c in px.columns]
    px = px.sort_index().ffill()
    return px


def rebuild(initial_capital, start=None, end=None, open_cost=0.0005,
            close_cost=0.001, state=None, calendar=None):
    """重建净值序列, 返回 NAV_COLUMNS 的 DataFrame。

    start/end: 日期字符串; 省略时 start=最早成交日, end=日历末日。
    日历用 qlib D.calendar(仅交易日), 避免把周末算进曲线。
    """
    state = _load_state() if state is None else state
    events = _events_from_state(state, open_cost, close_cost)
    if not events:
        return pd.DataFrame(columns=NAV_COLUMNS)

    from qlib.data import D
    cal = calendar if calendar is not None else D.calendar()
    cal = [pd.Timestamp(d).strftime("%Y-%m-%d") for d in cal]

    first_event = min(e["date"] for e in events)
    start = start or first_event
    end = end or cal[-1]
    days = [d for d in cal if start <= d <= end]
    if not days:
        return pd.DataFrame(columns=NAV_COLUMNS)

    codes = {e["code"] for e in events}
    px = _price_panel(codes, days[0], days[-1])

    by_date = {}
    for e in events:
        by_date.setdefault(e["date"], []).append(e)

    # 已实现盈亏按平仓日登记 (只用价差, 不含费 —— 与 closed[].pnl 同口径,
    # 便于和账本原值逐笔对账)
    realized_by_date = {}
    for c in state.get("closed", []):
        try:
            pnl = c.get("pnl")
            if pnl is None:
                pnl = (float(c["exit_price"]) - float(c["entry_price"])) * int(c["shares"])
            realized_by_date[str(c["exit_date"])] = (
                realized_by_date.get(str(c["exit_date"]), 0.0) + float(pnl))
        except (KeyError, TypeError, ValueError):
            continue

    cash = float(initial_capital)
    shares = {}
    last_px = {}
    realized = 0.0
    rows = []

    for d in days:
        for e in by_date.get(d, []):
            notional = e["shares"] * e["price"]
            if e["side"] == "buy":
                cash -= notional + e["fee"]
                shares[e["code"]] = shares.get(e["code"], 0) + e["shares"]
            else:
                cash += notional - e["fee"]
                shares[e["code"]] = shares.get(e["code"], 0) - e["shares"]
                if shares[e["code"]] <= 0:
                    shares.pop(e["code"], None)

        realized += realized_by_date.get(d, 0.0)

        if not px.empty:
            for code in shares:
                if code in px.columns and d in px.index:
                    v = px.at[d, code]
                    if pd.notna(v):
                        last_px[code] = float(v)

        mv = sum(q * last_px.get(c, 0.0) for c, q in shares.items())
        rows.append({
            "date": d,
            "cash": round(cash, 2),
            "market_value": round(mv, 2),
            "nav": round(cash + mv, 2),
            "positions": len(shares),
            "cum_realized_pnl": round(realized, 2),
        })

    return pd.DataFrame(rows, columns=NAV_COLUMNS)


def write_nav(df, path, keep_old=True):
    """按 date 合并写入; keep_old=True 时保留 csv 里已有但 df 未覆盖的日期。"""
    if df is None or df.empty:
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    if keep_old and path.exists():
        try:
            old = pd.read_csv(path, dtype={"date": str})
            merged = pd.concat([old, df], ignore_index=True)
        except Exception:
            merged = df
    else:
        merged = df
    merged["date"] = merged["date"].astype(str)
    merged = (merged.drop_duplicates(subset=["date"], keep="last")
                    .sort_values("date")
                    .reset_index(drop=True))
    merged = merged[NAV_COLUMNS]
    merged.to_csv(path, index=False, encoding="utf-8")
    return len(merged)


def summary(df, initial_capital):
    """给邮件/CLI 用的一行摘要。"""
    if df is None or df.empty:
        return {}
    first, last = df.iloc[0], df.iloc[-1]
    ret = last["nav"] / float(initial_capital) - 1 if initial_capital else None
    peak = df["nav"].cummax()
    mdd = float((df["nav"] / peak - 1).min())
    return {
        "start": first["date"],
        "end": last["date"],
        "days": len(df),
        "initial": float(initial_capital),
        "nav": float(last["nav"]),
        "return": ret,
        "mdd": mdd,
        "realized_pnl": float(last["cum_realized_pnl"]),
    }
