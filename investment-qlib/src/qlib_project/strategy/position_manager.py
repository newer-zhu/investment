"""趋势策略持仓管理与每日操作指导 (与回测 backtest_trend 规则一致)。

记录你的实盘持仓, 每天基于最新收盘价 + 持仓成本, 按回测同一套规则生成"明日操作提示":
  - 卖出: 止损 / 止盈 / 趋势破坏(跌破MA{ma}×缓冲) / 持有到期 / 大盘<MA20 全仓离场
  - 买入: 复用 apply_trend_buy_filter 的候选 (由 predict_day 传入 buy_result)
规则参数统一取自 constants.TREND_RULES, 与回测 backtest_trend 保持一致。

用法 (CLI):
  python position_manager.py --mode=status [--date YYYY-MM-DD]     # 持仓 + 明日操作指导
  python position_manager.py --mode=buy  --code SZ002156 --shares 500 --price 12.34 [--date YYYY-MM-DD]
  python position_manager.py --mode=sell --code SZ002156 --shares 500 --price 13.20 [--date YYYY-MM-DD]
  python position_manager.py --mode=reset                          # 清空持仓
"""
import json
import argparse
import pandas as pd
import numpy as np

from qlib_project.constants import TREND_POSITIONS_FILE, TREND_RULES
from qlib_project.strategy.trend_strategy import _ensure_qlib_init, _features_single_day
from qlib.data import D


# ============================================================
# 持仓状态 (JSON)
# ============================================================
def _load_state():
    """读取状态文件: {"holdings": [...], "closed": [...]}。损坏时返回空状态。"""
    if TREND_POSITIONS_FILE.exists():
        try:
            return json.loads(TREND_POSITIONS_FILE.read_text(encoding='utf-8')) or {}
        except Exception:
            return {}
    return {}


def load_holdings():
    """返回持仓列表 [{code, entry_date, entry_price, shares}, ...]。"""
    return _load_state().get("holdings", [])


def load_closed():
    """返回已平仓记录 [{code, exit_date, exit_price, reason}, ...] (用于止损冷却期)。"""
    return _load_state().get("closed", [])


def save_holdings(holdings, date_str, closed=None):
    """写回状态。closed 为 None 时保留原有平仓记录。"""
    TREND_POSITIONS_FILE.parent.mkdir(parents=True, exist_ok=True)
    if closed is None:
        closed = _load_state().get("closed", [])
    payload = {"updated_at": date_str, "holdings": holdings, "closed": closed}
    TREND_POSITIONS_FILE.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')


def add_holding(code, shares, price, date_str):
    """记录一笔买入 (同代码重复买入按均价合并)。"""
    holdings = load_holdings()
    code = code.upper()
    for h in holdings:
        if h["code"] == code:
            old_sh, old_px = h["shares"], h["entry_price"]
            new_sh = old_sh + shares
            h["entry_price"] = round((old_px * old_sh + price * shares) / new_sh, 4)
            h["shares"] = new_sh
            save_holdings(holdings, date_str)
            return h
    h = {"code": code, "entry_date": date_str, "entry_price": float(price), "shares": int(shares)}
    holdings.append(h)
    save_holdings(holdings, date_str)
    return h


def sell_holding(code, shares, price, date_str, reason=None):
    """记录一笔卖出 (shares 减到 0 则移除持仓)。

    reason 决定是否进入"止损冷却期"(与回测一致: 仅 止损/趋势破坏 触发 3 日内禁买)。
    未传时按盈亏/持有天数自动推断, 避免用户漏填导致冷却失效。

    平仓记录一律写全 shares / amount / pnl / pnl_pct, 让已实现盈亏能从账本自证,
    不必再回看建仓时的股数。部分卖出也会留一条(partial=True), 不丢已实现金额,
    但**不触发冷却期** —— 底仓还在, 不属于"止损离场", 且该票已被 held_codes 挡住。
    """
    holdings = load_holdings()
    code = code.upper()
    for h in holdings:
        if h["code"] == code:
            held = int(h.get("shares") or 0)
            sold = int(shares) if shares else held
            if sold <= 0:
                print(f"[WARN] {code} 卖出股数 {sold} 非法, 忽略")
                return None
            if sold > held:
                # 写多了会凭空造出已实现盈亏, 必须裁到实际持仓
                print(f"[WARN] {code} 卖出 {sold} 股 > 持仓 {held} 股, 按 {held} 股记账")
                sold = held
            if reason is None:
                reason = _infer_exit_reason(h, price, date_str)

            entry_px = float(h.get("entry_price") or 0)
            exit_px = float(price)
            pnl_amount = round((exit_px - entry_px) * sold, 2)
            pnl_pct = round(exit_px / entry_px - 1, 6) if entry_px else None
            h["shares"] = held - sold
            remain = max(h["shares"], 0)

            closed = load_closed()
            closed.append({
                "code": code,
                "entry_date": h.get("entry_date"),
                "entry_price": entry_px,
                "shares": sold,
                "exit_date": date_str,
                "exit_price": exit_px,
                "amount": round(exit_px * sold, 2),
                "pnl": pnl_amount,
                "pnl_pct": pnl_pct,
                "reason": reason,
                "partial": remain > 0,
            })
            closed = closed[-300:]              # 只留最近 300 条, 防文件膨胀
            if remain <= 0:
                holdings.remove(h)
            save_holdings(holdings, date_str, closed)
            return {
                "code": code,
                "sold_shares": sold,
                "remain_shares": remain,
                "exit_price": exit_px,
                "pnl": pnl_amount,
                "pnl_pct": pnl_pct,
                "reason": reason,
            }
    return None


def _closed_stats(closed=None):
    """已实现盈亏汇总 (按条累计, 跳过缺 shares 的历史记录)。"""
    closed = load_closed() if closed is None else closed
    rows, total, wins = [], 0.0, 0
    for c in closed:
        sh = c.get("shares")
        if not sh:
            continue                        # 旧记录没股数, 无法算金额
        pnl = c.get("pnl")
        if pnl is None:
            pnl = (float(c["exit_price"]) - float(c["entry_price"])) * int(sh)
        total += pnl
        wins += int(pnl > 0)
        rows.append((c, pnl))
    return {
        "n": len(rows),
        "total_pnl": round(total, 2),
        "win_rate": (wins / len(rows)) if rows else None,
        "rows": rows,
        "skipped": len(closed) - len(rows),
    }


def _infer_exit_reason(h, price, date_str, rules=None):
    """按回测口径推断卖出原因: 止损 / 止盈 / 到期 / 手动。"""
    rules = rules or TREND_RULES
    entry = float(h.get("entry_price") or 0)
    pnl = (float(price) / entry - 1) if entry else 0.0
    if pnl <= rules["stop_loss"]:
        return "止损"
    if pnl >= rules["take_profit"]:
        return "止盈"
    try:
        held = _held_days_safe(h.get("entry_date"), pd.Timestamp(date_str))
        if held >= rules["hold_days"]:
            return "到期"
    except Exception:
        pass
    return "手动"


# ============================================================
# 每日操作指导
# ============================================================
def _market_status(asof_date):
    """返回 (market_ok, hs300_close, hs300_ma20); 取不到大盘数据时视为健康 (fail-open)。

    判定与回测/预测共用 utils.market_gate (含滞回带与连续确认), 不再各写一份:
    否则加了滞回之后, 这里仍用裸 MA20, 邮件显示的大盘状态会和实际闸门对不上。

    注意 fail-open 只影响"是否暂停买入", 不会误清仓 (market_exit 关闭时)。
    """
    from qlib_project.utils.market_gate import gate_on_date

    return gate_on_date(asof_date,
                        buffer=float(TREND_RULES["market_gate_buffer"]),
                        confirm=int(TREND_RULES["market_gate_confirm"]))


def _held_days(entry_date, asof_ts, cal=None):
    """持有天数 (与回测 holding_days 同口径: 买入日不计入, 次交易日为第 1 天)。

    回测在 step T 用 asof=T-1 数据决策, 买入成交在 step D 收盘、到 step D+1 才记账 +1
    → 同一 asof 下回测 days = index(X)-index(D)+1。本指导在下一交易日 M=X+1 执行, 届时
    M 当天持有天数 = index(M)-index(D), 第 5 个交易日 close(D+5) 到期卖出。
    用 side='right'-1 取 "<= 该日的最近交易日", 日期越界/数据滞后时不会多算一天。
    """
    cal = D.calendar() if cal is None else cal
    entry_ts = pd.Timestamp(entry_date) if entry_date else pd.NaT
    if pd.isna(entry_ts):
        # entry_date 缺失/非法: 视为刚买入, 不让"到期"误触发卖出 (止损/止盈仍生效)
        return 0, -1, int(np.searchsorted(cal, pd.Timestamp(asof_ts), side='right')) - 1
    idx_entry = int(np.searchsorted(cal, entry_ts, side='right')) - 1
    idx_asof = int(np.searchsorted(cal, pd.Timestamp(asof_ts), side='right')) - 1
    return max(idx_asof - idx_entry + 1, 0), idx_entry, idx_asof


def _held_days_safe(entry_date, asof_ts, cal=None):
    """_held_days 的容错版: qlib 未初始化时用工作日近似 (仅用于 CLI 推断卖出原因)。"""
    try:
        return _held_days(entry_date, asof_ts, cal)[0]
    except Exception:
        try:
            n = int(np.busday_count(pd.Timestamp(entry_date).date(),
                                    pd.Timestamp(asof_ts).date()))
            return max(n, 0)
        except Exception:
            return 0


def _cooldown_blocked(asof_ts, rules, closed=None):
    """止损/趋势破坏卖出后 stop_cooldown_days 内禁止重买 (与回测 STOP_COOLDOWN_DAYS 同口径)。"""
    days = rules.get("stop_cooldown_days", 3)
    blocked = set()
    for c in (closed if closed is not None else load_closed()):
        if c.get("reason") not in ("止损", "趋势破坏"):
            continue
        if c.get("partial"):
            continue        # 部分卖出=减仓, 底仓还在, 不该禁买
        try:
            if (pd.Timestamp(asof_ts) - pd.Timestamp(c["exit_date"])).days <= days:
                blocked.add(str(c["code"]).upper())
        except Exception:
            continue
    return blocked


def _decide_hold_action(h, price, pnl, held_days, market_ok, feats, rules):
    """按回测优先级返回 (action, reason, trigger/参考价)。"""
    # 1) 市场风控: 大盘<MA20 全仓离场 (回测 market_exit)
    if rules.get("market_exit") and not market_ok:
        return "卖出", "市场风控(大盘<MA20)", None
    # 2) 持有到期
    if held_days >= rules["hold_days"]:
        return "卖出", f"持有{rules['hold_days']}日到期", None
    # 3) 止损 / 4) 止盈
    if pnl is not None:
        if pnl <= rules["stop_loss"]:
            return "卖出", "止损", round(float(h["entry_price"]) * (1 + rules["stop_loss"]), 3)
        if pnl >= rules["take_profit"]:
            return "卖出", "止盈", round(float(h["entry_price"]) * (1 + rules["take_profit"]), 3)
    # 5) 趋势破坏: 收盘 < MA{ma}×(1-缓冲), 需持有 >= trend_break_min_hold
    code = h["code"]
    ma = rules["trend_exit_ma"]
    bias_col = f"bias_{ma}d"
    has_bias = (bias_col in feats.columns) and (code in feats.index)
    if rules.get("trend_exit") and held_days >= rules.get("trend_break_min_hold", 2) and has_bias:
        bias = feats.loc[code, bias_col]
        if pd.notna(bias) and bias < -rules["trend_exit_buffer"]:
            ma_now = float(feats.loc[code, "price"]) / (1 + bias)      # 反推当前 MA
            return "卖出", f"趋势破坏(跌破MA{ma})", round(ma_now * (1 - rules["trend_exit_buffer"]), 3)
    # 否则持有, 给参考触发价
    triggers = {
        "止损价": round(float(h["entry_price"]) * (1 + rules["stop_loss"]), 3),
        "止盈价": round(float(h["entry_price"]) * (1 + rules["take_profit"]), 3),
    }
    if has_bias:
        bias = feats.loc[code, bias_col]
        if pd.notna(bias):
            ma_now = float(feats.loc[code, "price"]) / (1 + bias)
            triggers[f"趋势线MA{ma}(≈)"] = round(ma_now * (1 - rules["trend_exit_buffer"]), 3)
    trigger = " / ".join(f"{k} {v}" for k, v in triggers.items())
    return "持有", None, trigger


def build_daily_guidance(asof_date, market_ok=None, buy_result=None, rules=None,
                         buy_paused=None):
    """生成明日操作指导 (与回测规则一致)。

    asof_date: 决策基准日 (用该日收盘价判断)。
    market_ok: 大盘是否在 MA20 上方; None 则内部探测。
    buy_result: 今日买入候选 (predict_day 的 apply_trend_buy_filter 结果, 可为 None)。
    buy_paused: 大盘风控闸门是否关闭 (关闭时不出买入候选, 只保留持仓指导)。
                None 时按 rules["use_market_filter"] 自动判定, 与回测口径一致。
    """
    rules = rules or TREND_RULES
    _ensure_qlib_init()
    cal = D.calendar()
    asof_ts = pd.Timestamp(asof_date)

    # 大盘状态: 数值总取(邮件要显示 HS300/MA20, 且判断"缓冲带内"需要两者),
    # 但 market_ok 以调用方传入的为准 (predict_day 已经算过, 避免两处口径不一致)。
    _probe_ok, mkt_close, mkt_ma20 = _market_status(asof_ts)
    if market_ok is None:
        market_ok = _probe_ok

    # 闸门状态: 未显式指定时按规则自动判定 (回测 use_market_filter=True 且大盘<MA20 → 暂停买入)
    if buy_paused is None:
        buy_paused = bool(rules.get("use_market_filter")) and not market_ok

    holdings = load_holdings()
    actions = []
    if holdings:
        codes = [h["code"] for h in holdings]
        feats = _features_single_day(
            codes,
            # price 取真实价: qlib 的 $close 是复权价, 真实价 = $close / $factor
            # (用户记录的 entry_price 是真实买入价, 盈亏/现价/触发价都须用真实价对齐)
            ["$close / $factor",
             "$close / Mean($close, 5) - 1",
             "$close / Mean($close, 10) - 1"],
            asof_ts,
            ["price", "bias_5d", "bias_10d"],
        )
        for h in holdings:
            code = h["code"]
            price = None
            if code in feats.index:
                price = float(feats.loc[code, "price"])
            entry = float(h["entry_price"])
            pnl = (price / entry - 1) if price else None
            # 持有天数: 严格对齐回测 holding_days 口径 (买入日不计入), 见 _held_days 说明
            held_days, _, _ = _held_days(h["entry_date"], asof_ts, cal)

            action, reason, trigger = _decide_hold_action(
                h, price, pnl, held_days, market_ok, feats, rules)

            actions.append({
                "code": code,
                "entry_date": h.get("entry_date"),
                "entry_price": entry,
                "shares": h.get("shares"),
                "price": price,
                "pnl": pnl,
                "held_days": held_days,
                "action": action,
                "reason": reason,
                "trigger": trigger,
            })

    buy_codes = []
    if buy_result is not None and not buy_result.empty:
        buy_codes = [str(c).upper() for c in buy_result.index]

    # 止损冷却: 与回测一致 —— 止损/趋势破坏卖出后 N 日内禁止重买同一只票
    blocked = _cooldown_blocked(asof_ts, rules)
    cooldown_blocked = [c for c in buy_codes if c in blocked]
    buy_codes = [c for c in buy_codes if c not in blocked]

    # 已持仓的票不再重复推荐 (回测中 slots_left 会先扣掉持仓)
    held_codes = {h["code"].upper() for h in holdings}
    buy_codes = [c for c in buy_codes if c not in held_codes]

    # 仓位上限: 与回测 slots_left 一致 (明日要卖出的持仓会释放仓位)
    active = len([a for a in actions if a["action"] != "卖出"])
    slots_left = max(int(rules["max_positions"]) - active, 0)
    buy_codes = buy_codes[:slots_left]

    if buy_paused:
        buy_codes = []
        slots_left = 0

    return {
        "asof_date": asof_ts.strftime('%Y-%m-%d'),
        "market_ok": market_ok,
        "buy_paused": bool(buy_paused),
        "market_close": mkt_close,
        "market_ma20": mkt_ma20,
        "holdings": actions,
        "buy_codes": buy_codes,
        "slots_left": slots_left,
        "cooldown_blocked": cooldown_blocked,
        "cooldown_days": rules.get("stop_cooldown_days", 3),
        "max_positions": rules["max_positions"],
        "hold_days": rules["hold_days"],
        "stop_loss": rules["stop_loss"],
        "take_profit": rules["take_profit"],
    }


# ============================================================
# CLI
# ============================================================
def main():
    parser = argparse.ArgumentParser(description="趋势持仓管理与每日操作指导")
    parser.add_argument("--mode", choices=["status", "buy", "sell", "reset"], default="status")
    parser.add_argument("--date", type=str, default=pd.Timestamp.now().strftime('%Y-%m-%d'))
    parser.add_argument("--code", type=str)
    parser.add_argument("--shares", type=int)
    parser.add_argument("--price", type=float)
    parser.add_argument("--reason", type=str, default=None,
                        choices=["止损", "止盈", "趋势破坏", "到期", "市场风控", "手动"],
                        help="卖出原因; 省略则按盈亏/持有天数自动推断 (止损/趋势破坏会进入冷却期)")
    args = parser.parse_args()

    if args.mode == "reset":
        save_holdings([], args.date)
        print("已清空持仓")
        return
    if args.mode == "buy":
        if not (args.code and args.shares and args.price):
            print("buy 需要 --code --shares --price"); return
        add_holding(args.code, args.shares, args.price, args.date)
        print(f"已买入 {args.code.upper()} {args.shares}股 @{args.price} ({args.date})")
        return
    if args.mode == "sell":
        if not (args.code and args.shares and args.price):
            print("sell 需要 --code --shares --price"); return
        out = sell_holding(args.code, args.shares, args.price, args.date, reason=args.reason)
        if out:
            pnl_s = f"{out['pnl']:+,.2f} 元 ({out['pnl_pct']:+.2%})"
            print(f"已卖出 {out['code']} {out['sold_shares']}股 @{out['exit_price']}"
                  + (f" ({out['reason']})" if out["reason"] else "")
                  + f"  已实现 {pnl_s}")
            if out["remain_shares"] > 0:
                print(f"  仍有底仓 {out['remain_shares']} 股 (未清仓, 不进冷却期)")
        else:
            print(f"未找到持仓 {args.code}")
        return

    # status
    g = build_daily_guidance(args.date)
    print(f"决策基准日: {g['asof_date']}")
    mkt = "🟢 健康" if g["market_ok"] else "🔴 风险 (未站上 MA20+滞回带)"
    mkt_v = f"HS300={g['market_close']} MA20={g['market_ma20']}" if g["market_close"] is not None else ""
    print(f"大盘: {mkt}  {mkt_v}")
    if g.get("buy_paused"):
        print("闸门: ⛔ 暂停买入 (与回测 use_market_filter 口径一致, 已有持仓按规则管理)")
    if g.get("cooldown_blocked"):
        print(f"冷却: {', '.join(g['cooldown_blocked'])} "
              f"(止损/趋势破坏后 {g.get('cooldown_days')} 日内禁止重买)")
    print(f"持仓 {len(g['holdings'])} 只:")
    for a in g["holdings"]:
        pnl_s = f"{a['pnl']:+.2%}" if a["pnl"] is not None else "N/A"
        trig = f" ({a['trigger']})" if a["trigger"] else ""
        print(f"  {a['code']} 成本{a['entry_price']} 现价{a['price']} 盈亏{pnl_s} "
              f"持有{a['held_days']}天 -> {a['action']}{(' ' + a['reason']) if a['reason'] else ''}{trig}")
    if g["buy_codes"]:
        print(f"明日可买入候选 ({len(g['buy_codes'])}): {', '.join(g['buy_codes'])}")
    else:
        print("明日无可买入候选 (大盘风控或过滤无合格)")

    # --- 已实现盈亏 (来自 closed, 与持仓浮动分开看) ---
    st = _closed_stats()
    if st["n"]:
        wr = f"{st['win_rate']:.0%}" if st["win_rate"] is not None else "N/A"
        print(f"\n已平仓 {st['n']} 笔 | 累计已实现 {st['total_pnl']:+,.2f} 元 | 胜率 {wr}")
        for c, pnl in st["rows"][-5:]:
            print(f"  {str(c['exit_date'])[:10]} {c['code']} {c['shares']}股 "
                  f"{c['entry_price']}→{c['exit_price']} {pnl:+,.2f} 元 "
                  f"({(c.get('pnl_pct') if c.get('pnl_pct') is not None else 0):+.2%}) "
                  f"{c.get('reason', '')}")
        if st["skipped"]:
            print(f"  (另有 {st['skipped']} 条旧记录无股数, 未计入金额)")


if __name__ == "__main__":
    main()
