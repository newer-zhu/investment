"""
趋势策略独立回测 (仅验证 trend 策略, 带止盈/止损)

执行时序 (无前视):
  T日收盘: 用 T 日收盘数据出信号/做止盈止损判定 (asof = 上一交易日)
  T日收盘: 按 T 日收盘价统一成交 (买卖都是收盘价, 含到期卖出)
  即 "T-1收盘决策 → T收盘执行"。决策只用上一交易日及以前的数据, 无前视。
  (对比: 若 deal_price="open" 则是"次日开盘执行", 追涨策略会追高开、卖低开, 通常更差)

核心修复与设计 (基于对 qlib 执行机制的排查):
  1. 按「实际成交」记账 (execute_result): 只有真正成交的买卖才入账,
     杜绝 qlib 涨跌停拒单造成的幻影持仓与重复卖出。
  2. 止盈/止损/趋势破坏(跌破趋势均线, 默认MA10+缓冲)/市场风控离场/持有到期 多重卖出规则。
  3. 买入前剔除涨停/一字板 (买不进的不买, 与选股池逻辑一致)。
  4. 持仓等权分仓 (1/max_positions), 避免单票过度集中。
  5. 正确处理 D.features 的 MultiIndex (instrument, datetime),
     避免止损止盈因索引错位而失效。

用法:
  # 默认持有 3 只股票
  python backtest_trend.py --start 2026-02-15 --end 2026-07-25
  # 持有股票数可配置(--max-positions), 每次买入数(--topk), 止盈止损等均可调
  python backtest_trend.py --max-positions 3 --topk 3 --stop-loss -0.06 --take-profit 0.12
"""
from pathlib import Path
import argparse
import pandas as pd
import numpy as np
import qlib
from qlib.data import D
from qlib.strategy.base import BaseStrategy
from qlib.backtest.decision import OrderDir, TradeDecisionWO, OrderHelper
from qlib.backtest import backtest
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from qlib_project.constants import DATA_PATH, TREND_SIGNAL_FILE, TREND_RULES, TREND_BACKTEST_SUMMARY
from qlib_project.utils.market_gate import gate_series, compute_gate

# 与趋势实盘 (trend_strategy.predict_day) 共用同一套买入过滤与行情读取, 保证回测与实盘一致。
# _limit_up_threshold / _features_single_day 曾在本文件各写一份, 已统一到实盘侧单一来源。
from qlib_project.strategy.trend_strategy import (
    apply_trend_buy_filter, _features_single_day,
)

# 保留原始引用: 后面装特征面板缓存时要用它做"未命中"回落, 避免多次安装互相嵌套。
_ORIG_FEATURES_SINGLE_DAY = _features_single_day


# ============================================================
# 单日特征缓存: 全区间一次取数, 逐日切片
# ============================================================
# 逐日循环里每天都要调一次 _features_single_day。D.features 每次都会走一遍 qlib
# 表达式引擎(默认 kernels=6 还要现拉多进程), 单日上千只票就要几秒 —— 全年 200 天
# 的纯取数时间会到半小时以上, 之前网格实验慢到跑不完就是这个原因。
# 这里把回测区间内需要的表达式一次性查出来按日期切好; 数值与"每天单独查一次"
# 完全一致(同一表达式、同一份 bin, 只是把区间从 1 天扩到整段)。
_FEATURE_PANEL_EXPRS = (
    "$close",
    "$close / Mean($close, 5) - 1",
    "$close / Mean($close, 10) - 1",
    "$close / Mean($close, 20) - 1",
    "$amount / Mean($amount, 5)",
    "($close / Ref($close, 1)) * (Ref($factor, 1) / $factor) - 1",
)
# 同一进程内反复回测(参数网格/调参)时, 面板参数通常完全一样, 直接复用
_PANEL_MEMO: dict = {}


def _build_feature_panel(codes, start, end):
    """一次性取好 codes 在整个区间的特征, 返回 {日期: DataFrame(index=instrument)}。

    失败/为空时返回 {} → 调用方退化为逐日查库(慢但结果一样), 不影响正确性。
    """
    key = (tuple(sorted(codes)), start, end)
    if key in _PANEL_MEMO:
        return _PANEL_MEMO[key]
    try:
        df = D.features(list(codes), list(_FEATURE_PANEL_EXPRS),
                        start_time=start, end_time=end)
    except Exception as e:                                  # noqa: BLE001
        print(f"⚠️ 特征面板预取失败, 退化为逐日查询: {e}")
        return {}
    if df is None or df.empty:
        return {}
    df = df.reset_index()
    df["instrument"] = df["instrument"].astype(str).str.upper()
    df["datetime"] = pd.to_datetime(df["datetime"])
    # D.features 列顺序 == 表达式顺序, 按原序改名(不能用排序后的列, 会错位)
    field_cols = list(df.columns)[2:len(_FEATURE_PANEL_EXPRS) + 2]
    df = df.rename(columns=dict(zip(field_cols, _FEATURE_PANEL_EXPRS)))
    panel = {d: sub.set_index("instrument")[list(_FEATURE_PANEL_EXPRS)]
             for d, sub in df.groupby("datetime", sort=False)}
    _PANEL_MEMO[key] = panel
    return panel


def _install_feature_cache(panel):
    """把面板装成 _features_single_day 的加速版: 命中走内存, 未命中回落原函数。

    先无条件还原成原函数: 同一进程里连续跑多组参数时(其中某组用了 --no-panel-cache),
    否则会残留上一组的面板, 拿到过期数据。
    """
    globals()["_features_single_day"] = _ORIG_FEATURES_SINGLE_DAY
    # apply_trend_buy_filter 内部调的是 trend_strategy 模块里的同名函数, 同样要还原/替换
    import qlib_project.strategy.trend_strategy as _ts
    _ts._features_single_day = _ORIG_FEATURES_SINGLE_DAY
    if not panel:
        return

    def cached(codes, fields, trade_date, names):
        if not codes:
            return pd.DataFrame(columns=names)
        sub = panel.get(pd.Timestamp(trade_date).normalize())
        if sub is None or any(f not in sub.columns for f in fields):
            return _ORIG_FEATURES_SINGLE_DAY(codes, fields, trade_date, names)
        idx = sub.index.intersection(pd.Index([str(c).upper() for c in codes]))
        if len(idx) == 0:
            return pd.DataFrame(columns=names)
        out = sub.loc[idx, list(fields)].copy()
        out.columns = names
        return out

    globals()["_features_single_day"] = cached
    # apply_trend_buy_filter 内部调的是 trend_strategy 模块里的同名函数, 同样替换
    import qlib_project.strategy.trend_strategy as _ts
    _ts._features_single_day = cached


# ============================================================
# 策略
# ============================================================
# 逐笔平仓汇总 (backtest() 不返回策略实例, 用模块级 list 把明细带回 main 做统计)
TRADE_SINK: list = []
# 闸门翻态次数等运行期统计 (同上, 供 main 汇总)
GATE_STATS: dict = {}


class TrendBacktestStrategy(BaseStrategy):
    """
    趋势跟踪回测策略
      - 买入: 最新信号(未过期)按 score 取 topk, 过滤涨停/低价/放量杀跌,
              等权分仓 (每仓 1/max_positions)
      - 卖出: 止盈 / 止损 / 趋势破坏(跌破MA5/MA10+缓冲) / 市场风控离场 / 持有到期, 先到先卖
      - 冷却: 止损/趋势破坏卖出后 STOP_COOLDOWN_DAYS 内禁止重买同一只票
              (止盈/到期属策略主动兑现, 不进入冷却)
      - 记账: 基于 execute_result 实际成交, 防止涨跌停拒单造成幻影持仓
    """

    # 止损/趋势破坏卖出后的冷却期(自然日, 约 2 个交易日)。
    # 防止同一只票止损卖出后隔天又被旧信号买回 → 反复止损(whipsaw)。
    # 与实盘 position_manager 共用 constants.TREND_RULES["stop_cooldown_days"]
    STOP_COOLDOWN_DAYS = TREND_RULES.get("stop_cooldown_days", 3)

    def __init__(self, signal, topk=2, max_positions=3, hold_days=5,
                 stop_loss=-0.08, take_profit=0.10, trend_exit=True,
                 min_price=1.0, signal_max_age=10, use_market_filter=False,
                 vol_ratio_max=1.5, trend_break_min_hold=2,
                 max_bias_20d=None, max_cum5=None,
                 market_exit=True, trend_exit_ma=10, trend_exit_buffer=0.01,
                 market_gate_buffer=0.0, market_gate_confirm=1,
                 gate_slots=None, model_breaker_map=None,
                 cooldown_days=None, cooldown_all_exits=False, **kwargs):
        self.signal = signal
        self.topk = topk
        self.max_positions = max_positions
        self.hold_days = hold_days
        self.stop_loss = stop_loss
        self.take_profit = take_profit
        self.trend_exit = trend_exit
        self.min_price = min_price
        self.signal_max_age = signal_max_age
        self.use_market_filter = use_market_filter
        self.vol_ratio_max = vol_ratio_max
        self.max_bias_20d = max_bias_20d              # 买入端 bias_20d 上界(None=不限)
        self.max_cum5 = max_cum5                      # 买入端 近5日累计涨幅上界(None=不限, 默认关闭)
        self.trend_break_min_hold = trend_break_min_hold  # 趋势破坏退出的最短持有天数
        self.market_exit = market_exit                    # 大盘<MA20 时全仓离场
        self.trend_exit_ma = trend_exit_ma                # 趋势破坏均线周期(5/10)
        self.trend_exit_buffer = trend_exit_buffer        # 趋势破坏缓冲带(收盘需跌破均线该比例才触发)
        self.market_gate_buffer = float(market_gate_buffer)   # 闸门滞回带半宽(0=原逻辑)
        self.market_gate_confirm = int(market_gate_confirm)   # 闸门翻态需连续确认天数
        # 分层仓位(可选): "偏离度阈值:目标仓位数" 的逗号列表, 例如 "0.02:3,0.00:2"
        #   → 收盘高于 MA20 2% 时满仓 3 只; 0~2% 时只允许 2 只; 跌破下轨 → 0 只。
        # 目的: 把"0% 或 100%"的二元开关换成连续档位, 缓解"开闸即满仓、单批建仓决定整月"。
        # 只影响开仓上限, 不强制减仓 (避免为降档而卖出, 白付摩擦)。
        # 置 None = 保持原二元行为。
        self.gate_slots_spec = gate_slots or ""
        self.gate_slots = self._parse_gate_slots(self.gate_slots_spec)
        # 模型失效熔断(可选): {date_str: triggered} 逐日查表, None=关闭。
        # 表由独立脚本按生产 model_breaker 同口径预生成(滞后 lag、滚动 roll、连续 need 日),
        # 回测里只查表不做二次计算 —— 避免回测与生产各算一套导致口径漂移。
        # 语义与实盘一致: 触发日只停"新买入", 不强制清仓(与闸门关闭同处理)。
        self.model_breaker_map = model_breaker_map or {}
        self._breaker_days = 0       # 实际因熔断而放弃买入的交易日数(诊断用)
        # 冷却期: 默认只对"止损/趋势破坏"生效(止盈/到期属主动兑现)。
        # cooldown_all_exits=True 时所有卖出原因都冷却 —— 用于验证"卖出后立刻买回同票"的摩擦成本。
        self.stop_cooldown_days = int(cooldown_days or self.STOP_COOLDOWN_DAYS)
        self.cooldown_all_exits = bool(cooldown_all_exits)

        # 持仓簿记 (只记录实际成交的持仓)
        self.holding_days: dict = {}     # stock -> 已持有天数
        self.entry_prices: dict = {}     # stock -> 实际成交价
        self.last_update_date = None
        self._market_ok = True
        # 大盘风控的"上次计算日", 必须与 last_update_date 解耦:
        # 原先复用 last_update_date 判断, 但它在步骤2已经被置为当日值 → 判断恒为 False,
        # 导致 _market_ok 永远停在初始值 True, "暂停买入/市场风控离场"两个开关从未生效。
        self._market_date = None
        # 闸门状态缓存: 一次性算出整段(含 warmup)的 MA20 闸门序列, 逐日查表。
        # 与实盘 gate_on_date 用同一个状态机, 且都带同样的历史 warmup, 结果严格一致。
        self._gate_map = None
        self._gate_dev_map = {}     # 日期 -> 指数相对 MA20 的偏离度 (close/ma20 - 1)
        self._gate_count = 0        # 翻态次数(用于对照实验的 whipsaw 统计)

        # 交易日志 (用于胜率统计)
        self.trades = []                 # list[dict]
        self.trade_open: dict = {}       # stock -> 开仓记录(成本/成交日)
        # 委托台账: 决策日登记, 成交日(下一 step)按真实成交价入账。
        # 不能在决策时就记账 —— 跌停拒单(deal_amount=0)会留下"幻影平仓", 且真实成交价未知。
        self.pending_buy_date: dict = {}     # stock -> 委托日(= 该委托的成交日, 收盘成交)
        self.pending_sell: dict = {}         # stock -> {"reason":..., "date":...}
        # 止损冷却: stock -> 最近一次"止损/趋势破坏"卖出的日期 (止盈/到期不记)
        self.stop_cooldown_until: dict = {}
        # 缓存交易日历, 用于计算"决策基准日"(上一交易日, 收盘后才出信号/决策)
        self.cal = D.calendar()
        super().__init__(**kwargs)

    # ---------------- 大盘闸门 ----------------
    @staticmethod
    def _parse_gate_slots(spec):
        """解析 "0.02:3,0.00:2" → [(0.02, 3), (0.00, 2)] (按阈值降序)。

        写错格式不抛异常, 直接忽略该层并打印提示: 风控参数错误不该让回测崩掉。
        """
        if not spec:
            return []
        out = []
        for part in str(spec).split(","):
            part = part.strip()
            if not part:
                continue
            try:
                thr_s, slot_s = part.split(":")
                out.append((float(thr_s), int(slot_s)))
            except ValueError:
                print(f"⚠️ --gate-slots 无法解析 '{part}', 已忽略")
        return sorted(out, key=lambda x: x[0], reverse=True)

    def _target_slots(self, asof_ts):
        """当日允许的最大持仓只数 (0 = 暂停买入)。

        语义分工 (重要):
          - 闸门 (_market_ok) 决定"能不能买": 关闭 → 0 只。带内(滞回带)仍算开着。
          - 分层 (gate_slots) 只决定"开着的时候用几个槽": 1 ~ max_positions。
        不能让分层去覆盖闸门 —— 否则 "0.00:1" 会把 MA20 下方 0~1% 的带内日子
        也停成空仓, 等于偷偷把闸门改严了, 对照实验就不再是"只改仓位"。
        """
        if not self.gate_slots:
            return self.max_positions if self._market_ok else 0
        if not self._market_ok:
            return 0
        # 闸门开着: 逐档往下找; 带内(偏离度低于最低档阈值)退到最低档, 且至少 1 只
        floor_slots = max(1, min(self.gate_slots[-1][1], self.max_positions))
        dev = self._gate_dev_map.get(pd.Timestamp(asof_ts).strftime("%Y-%m-%d"))
        if dev is None or not np.isfinite(dev):
            return self.max_positions          # 取不到偏离度: fail-open, 不因数据缺失而减仓
        for thr, slots in self.gate_slots:
            if dev >= thr:
                return max(1, min(int(slots), self.max_positions))
        return floor_slots

    def _market_ok_on(self, asof_ts):
        """返回 asof 日大盘闸门状态 (True=可买入)。

        整段闸门序列一次性算好并缓存: 起点取信号首日往前 60 天做 warmup,
        终点取信号末日往后 15 天, 覆盖整个回测窗口。逐日查表, 不再每天查库。
        状态机与实盘 gate_on_date 完全一致 (utils/market_gate.compute_gate)。
        """
        if self._gate_map is None:
            sig_idx = pd.to_datetime(self.signal.index.get_level_values("datetime"))
            lo = sig_idx.min() - pd.Timedelta(days=60)
            hi = sig_idx.max() + pd.Timedelta(days=15)
            ser = gate_series(lo, hi, buffer=self.market_gate_buffer,
                              confirm=self.market_gate_confirm)
            if ser.empty:
                print("⚠️ 大盘闸门序列为空 (取不到 SH000300 行情) → 按健康处理, 不拦截")
                self._gate_map = {}
            else:
                oks = ser["ok"].to_numpy()
                flips = int((oks[1:] != oks[:-1]).sum())
                self._gate_count = flips
                GATE_STATS["flips"] = flips
                self._gate_map = {d.strftime("%Y-%m-%d"): bool(v)
                                  for d, v in zip(ser.index, ser["ok"])}
                self._gate_dev_map = {d.strftime("%Y-%m-%d"): float(c) / float(m) - 1.0
                                      for d, c, m in zip(ser.index, ser["close"], ser["ma20"])
                                      if m and np.isfinite(m) and np.isfinite(c)}
                print(f"🚦 闸门参数: 滞回带 {self.market_gate_buffer:.1%} / "
                      f"连续确认 {self.market_gate_confirm} 天 → 区间内翻态 {flips} 次")
                # 打印当前参数下的开关日期, 便于直观对照 whipsaw 是否减少
                prev = None
                for d, v in self._gate_map.items():
                    if prev is not None and v != prev:
                        print(f"🚦 [{d}] 闸门{'关闭 → 暂停买入' if not v else '打开 → 恢复买入'}")
                    prev = v
        return self._gate_map.get(pd.Timestamp(asof_ts).strftime("%Y-%m-%d"), True)

    # ---------------- 持仓获取 ----------------
    def get_current_holdings(self):
        holdings = {}
        if hasattr(self, "trade_position"):
            for stock in self.trade_position.get_stock_list():
                pos = self.trade_position.get_stock_amount(stock)
                if pos and pos > 0:
                    holdings[stock] = pos
        return holdings

    # ---------------- 主决策 ----------------
    def generate_trade_decision(self, execute_result=None):
        trade_date, _ = self.trade_calendar.get_step_time()
        trade_date_str = pd.Timestamp(trade_date).strftime("%Y-%m-%d")
        order_list = []

        # 决策基准日 asof = 上一交易日: 只用 asof 及以前的收盘数据出信号/做止盈止损判定,
        # 委托在 T 日按 T 日收盘价成交 (deal_price="close", 见 exchange_kwargs), 即 "T-1 决策 → T 收盘执行"。
        # 所有信号/止盈/止损/到期判断都用 asof 收盘数据, 不含 T 日任何信息, 无前视。
        _td_ts = pd.Timestamp(trade_date)
        asof_idx = int(np.searchsorted(self.cal, _td_ts)) - 1
        if asof_idx < 0:                      # 回测起始日无上一交易日, 空仓等待
            return TradeDecisionWO(order_list, self)
        asof_date = self.cal[asof_idx]
        asof_str = pd.Timestamp(asof_date).strftime("%Y-%m-%d")

        # 1️⃣ 按上一日实际成交更新簿记 (涨跌停拒单的 order.deal_amount=0, 不入账)
        if execute_result is not None:
            for item in execute_result:
                if not isinstance(item, (tuple, list)) or len(item) < 4:
                    continue
                order, _val, _cost, trade_price = item[:4]
                deal = getattr(order, "deal_amount", 0) or 0
                if deal <= 1e-5:
                    continue
                stock_id = order.stock_id
                if order.direction == OrderDir.BUY:
                    self.holding_days[stock_id] = 0
                    self.entry_prices[stock_id] = trade_price
                    # 成交日 = 该委托的决策日 (本回测 deal_price="close", 当日收盘成交)
                    fill_date = self.pending_buy_date.pop(stock_id, trade_date_str)
                    if stock_id not in self.trade_open:
                        self.trade_open[stock_id] = {"date": fill_date, "price": trade_price}
                elif order.direction == OrderDir.SELL:
                    # 部分成交(极端情况): 不清簿记、不记平仓, 下一日继续卖剩余部分
                    ordered = getattr(order, "amount", 0) or 0
                    if ordered > 0 and deal + 1e-5 < ordered:
                        continue
                    self.holding_days.pop(stock_id, None)
                    self.entry_prices.pop(stock_id, None)
                    pend = self.pending_sell.pop(stock_id, {})
                    # 只有成交才平仓记账: 拒单则保留 trade_open, 下一日会重新下卖单
                    if stock_id in self.trade_open:
                        opened = self.trade_open.pop(stock_id)
                        entry_px = float(opened["price"]) or float("nan")
                        _ok_entry = bool(entry_px) and np.isfinite(entry_px)
                        _rec = {
                            "code": stock_id,
                            "buy_date": opened["date"],
                            "sell_date": pend.get("date", trade_date_str),
                            "buy_price": entry_px,
                            # 用真实成交价, 而不是决策日的收盘价估算
                            "sell_price": float(trade_price),
                            "pnl": (float(trade_price) / entry_px - 1) if _ok_entry else 0.0,
                            "reason": pend.get("reason", "?"),
                        }
                        self.trades.append(_rec)
                        # 同时写入模块级汇总表: backtest() 只返回 report/indicator,
                        # 拿不到策略实例, 靠这个把逐笔交易带回 main() 做胜率统计。
                        TRADE_SINK.append(dict(_rec))

        current_holdings = self.get_current_holdings()

        # 2️⃣ 每日递增持有天数 + 清理已离场记录
        if self.last_update_date != trade_date_str:
            for stock in list(self.holding_days.keys()):
                if stock not in current_holdings:
                    self.holding_days.pop(stock, None)
                    self.entry_prices.pop(stock, None)
            for stock in current_holdings.keys():
                if stock not in self.holding_days:
                    self.holding_days[stock] = 0
                else:
                    self.holding_days[stock] += 1
            self.last_update_date = trade_date_str

        # 3️⃣ 卖出决策: 市场风控离场 / 止盈 / 止损 / 趋势破坏 / 到期
        prices_df = _features_single_day(
            list(current_holdings.keys()),
            ["$close",
             "$close / Mean($close, 5) - 1",
             "$close / Mean($close, 10) - 1"],
            asof_date,        # 决策基准日收盘价(T 日收盘成交, 无前视)
            ["price", "bias_5d", "bias_10d"],
        )

        # 大盘 MA20 风控 (每日一次): 供"暂停买入"与"市场风控离场"共用
        # 注意用独立的 _market_date 判断(不能用 last_update_date, 它在步骤2已等于当日)
        if (self.use_market_filter or self.market_exit) and self._market_date != trade_date_str:
            ok_now = self._market_ok_on(asof_date)
            prev_ok = self._market_ok
            self._market_ok = ok_now
            if prev_ok and not ok_now:
                print(f"[{trade_date_str}] ⚠️ 大盘跌破 MA20 (asof {asof_str}) "
                      f"→ 暂停买入")
            elif not prev_ok and ok_now:
                print(f"[{trade_date_str}] ✅ 大盘重回 MA20 (asof {asof_str}) → 恢复买入")
            self._market_date = trade_date_str

        # 市场风险离场: 大盘<MA20 时全仓卖出 (避免7月式 beta 回撤; 决策只用 asof 收盘, 无前视)
        if self.market_exit and not self._market_ok and current_holdings:
            for stock, amount in current_holdings.items():
                if stock not in prices_df.index:
                    continue                      # 无行情(停牌等), 次日再试
                price = float(prices_df.loc[stock, "price"])
                if not np.isfinite(price) or price <= 0:
                    continue
                entry = self.entry_prices.get(stock)
                pnl = (price / entry - 1) if entry else 0.0
                order_list.append(
                    OrderHelper.create(code=stock, amount=amount, direction=OrderDir.SELL)
                )
                self.pending_sell[stock] = {"reason": "市场风控", "date": trade_date_str}
                print(f"[{trade_date_str}] 🔴 委托卖出(市场风控): {stock} 盈亏≈{pnl:+.2%}")
            return TradeDecisionWO(order_list, self)

        stocks_to_sell = set()
        for stock, amount in current_holdings.items():
            if stock not in prices_df.index:
                continue                      # 无行情(停牌等), 次日再试
            price = float(prices_df.loc[stock, "price"])
            if not np.isfinite(price) or price <= 0:
                continue
            days = self.holding_days.get(stock, 0)
            entry = self.entry_prices.get(stock)
            pnl = (price / entry - 1) if entry else 0.0

            reason = None
            if days >= self.hold_days:
                reason = f"T+{self.hold_days}到期"
            elif entry and pnl <= self.stop_loss:
                reason = "止损"
            elif entry and pnl >= self.take_profit:
                reason = "止盈"
            # 趋势破坏: 收盘跌破趋势均线(默认MA10)且低于缓冲带, 需持有>=trend_break_min_hold 天才触发
            # (MA5 太灵敏易被动量洗出, 用更长均线+缓冲带减少 whipsaw); 止损不受此限制, 随时生效
            elif self.trend_exit and days >= self.trend_break_min_hold \
                    and prices_df.loc[stock, f"bias_{self.trend_exit_ma}d"] < -self.trend_exit_buffer:
                reason = "趋势破坏"

            if reason:
                stocks_to_sell.add(stock)
                order_list.append(
                    OrderHelper.create(code=stock, amount=amount, direction=OrderDir.SELL)
                )
                # 只登记委托, 平仓在次日收到成交回报时按真实成交价入账 (跌停拒单不会产生幻影交易)
                self.pending_sell[stock] = {"reason": reason, "date": trade_date_str}
                # 止损/趋势破坏 → 进入冷却期, 防止次日被旧信号买回反复止损
                # (cooldown_all_exits=True 时到期/止盈也冷却, 用来压掉"卖出即买回"的摩擦)
                if self.cooldown_all_exits or reason in ("止损", "趋势破坏"):
                    self.stop_cooldown_until[stock] = trade_date_str
                print(f"[{trade_date_str}] 🔴 委托卖出({reason}): {stock} 盈亏≈{pnl:+.2%}")

        # 4️⃣ 买入决策 (大盘<MA20 暂停买入, 不清仓 —— 清仓由"市场风控离场"负责)
        # 目标仓位数由闸门给出: 分层模式按"指数相对 MA20 的偏离度"取档, 未配置时退化为二元(满或零)。
        target_slots = self.max_positions if not self.use_market_filter else self._target_slots(asof_date)
        # 模型失效熔断: 与闸门同语义(只停买入、不清仓), 但独立于 use_market_filter ——
        # "关掉大盘风控"不该顺带把熔断也关掉, 否则两个开关互相污染, 对照实验就不干净了。
        _brk = bool(self.model_breaker_map.get(asof_str))
        _gate_open = target_slots > 0
        # 只在"闸门本来开着、熔断把它关掉"时才计为熔断拦截 —— 否则闸门关着时也会
        # 打上熔断标签, 日志会显得熔断天天在救场, 掩盖"熔断与闸门高度共线"这个事实。
        if _brk and _gate_open:
            self._breaker_days += 1
            GATE_STATS["breaker_days"] = self._breaker_days
            target_slots = 0
        if target_slots <= 0:
            _why = "模型失效熔断" if (_brk and _gate_open) else "大盘在 MA20 下方"
            print(f"[{trade_date_str}] ⚠️ {_why}，暂停买入")
            return TradeDecisionWO(order_list, self)
        if self.gate_slots and target_slots < self.max_positions:
            dev = self._gate_dev_map.get(asof_str, float("nan"))
            print(f"[{trade_date_str}] 🟡 偏离 MA20 {dev:+.2%} → 分层限仓 {target_slots}/{self.max_positions} 只")

        active = len([s for s in current_holdings if s not in stocks_to_sell])
        slots_left = target_slots - active
        if slots_left <= 0:
            return TradeDecisionWO(order_list, self)

        # --- 信号时效 (只用到 asof=上一交易日收盘的信号, 无前视) ---
        sig_dates = pd.to_datetime(self.signal.index.get_level_values("datetime"))
        sig_strs = sig_dates.strftime("%Y-%m-%d")
        valid_mask = sig_strs <= asof_str
        if not valid_mask.any():
            return TradeDecisionWO(order_list, self)
        latest_sig = sig_strs[valid_mask].max()
        age = (pd.Timestamp(trade_date_str) - pd.Timestamp(latest_sig)).days
        if age > self.signal_max_age:
            print(f"[{trade_date_str}] ⚠️ 信号过期({latest_sig}, {age}天前), 跳过买入")
            return TradeDecisionWO(order_list, self)

        cur_scores = self.signal[sig_strs == latest_sig]
        if isinstance(cur_scores, pd.DataFrame):
            cur_scores = cur_scores["score"] if "score" in cur_scores.columns else cur_scores.iloc[:, 0]
        if cur_scores.empty:
            return TradeDecisionWO(order_list, self)

        # --- 候选过滤: 与趋势实盘 (trend_strategy.predict_day) 共用同一函数, 保证二者一致 ---
        # 用 asof(上一交易日)收盘数据做筛选, T 日收盘成交, 无前视
        sc = cur_scores.reset_index()
        sc["instrument"] = sc["instrument"].astype(str).str.upper()
        sc = sc.set_index("instrument")["score"]
        safe, _ = apply_trend_buy_filter(
            sc, asof_date=asof_date, topk=self.topk,
            min_price=self.min_price, vol_ratio_max=self.vol_ratio_max,
            max_bias_20d=self.max_bias_20d,
            max_cum5=self.max_cum5,
        )
        if safe.empty:
            return TradeDecisionWO(order_list, self)
        topk_list = safe.index.tolist()

        account = self.common_infra.get("trade_account")
        cash = account.get_cash() if hasattr(account, "get_cash") else getattr(account, "current_cash", 0)

        # 止损冷却: 计算冷却期内禁止重买的集合, 并顺带清理过期记录
        cooldown_reject = set()
        expired = []
        for s, d in list(self.stop_cooldown_until.items()):
            if (pd.Timestamp(trade_date_str) - pd.Timestamp(d)).days <= self.stop_cooldown_days:
                cooldown_reject.add(s)
            else:
                expired.append(s)
        for s in expired:
            self.stop_cooldown_until.pop(s, None)

        to_buy = [
            s for s in topk_list
            if (s not in current_holdings) and (s not in stocks_to_sell)
            # 止损冷却: 止损/趋势破坏卖出后冷却期内禁止重买同一只票
            and (s not in cooldown_reject)
        ][:slots_left]
        if to_buy and cash > 0:
            # 等权分仓: 每仓 = 现金 * 0.98 / max_positions (避免单票过度集中)
            cash_per = (cash * 0.98) / self.max_positions
            for stock in to_buy:
                price = float(safe.loc[stock, "close_price"])
                if not np.isfinite(price) or price <= 0:
                    continue
                shares = int(cash_per / price / 100) * 100
                if shares > 0:
                    order_list.append(
                        OrderHelper.create(code=stock, amount=shares, direction=OrderDir.BUY)
                    )
                    # 登记委托日: 成交后用它作为买入日 (deal_price="close", 决策日即成交日)
                    self.pending_buy_date[stock] = trade_date_str
                    print(f"[{trade_date_str}] 🟢 买入: {stock} ({shares}股 @{price:.2f}, "
                          f"bias={safe.loc[stock,'bias_5d']:.3f}, score={safe.loc[stock,'score']:.2f})")
                    # 成本在下一日按实际成交价入账 (见步骤1)

        return TradeDecisionWO(order_list, self)


# ============================================================
# 主流程
# ============================================================
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pred", type=str, default=None, help="信号文件, 默认 TREND_SIGNAL_FILE")
    parser.add_argument("--start", type=str, default=TREND_RULES["backtest_start"],
                        help="回测起点; 默认取 TREND_RULES.backtest_start (需覆盖一次完整闸门开→关)")
    parser.add_argument("--end", type=str, default=None,
                        help="回测终点; 省略 = 信号最后一天 + signal_max_age 自然日 (让最后一批仓走完)")
    parser.add_argument("--topk", type=int, default=TREND_RULES["topk"], help="每次买入的股票数(信号日)")
    parser.add_argument("--max-positions", type=int, default=TREND_RULES["max_positions"], help="持有股票数上限")
    parser.add_argument("--hold-days", type=int, default=TREND_RULES["hold_days"])
    parser.add_argument("--stop-loss", type=float, default=TREND_RULES["stop_loss"])
    parser.add_argument("--take-profit", type=float, default=TREND_RULES["take_profit"])
    parser.add_argument("--trend-exit", type=int, default=int(TREND_RULES["trend_exit"]), help="趋势破坏退出(1开0关)")
    parser.add_argument("--trend-exit-ma", type=int, default=TREND_RULES["trend_exit_ma"],
                        help="趋势破坏均线周期(5=MA5, 10=MA10, 默认10更钝化少被洗)")
    parser.add_argument("--trend-exit-buffer", type=float, default=TREND_RULES["trend_exit_buffer"],
                        help="趋势破坏缓冲带: 收盘需跌破均线该比例才触发(0=关闭缓冲)")
    parser.add_argument("--trend-break-min-hold", type=int, default=TREND_RULES["trend_break_min_hold"],
                        help="趋势破坏退出的最短持有天数(持有<该天数不触发, 止损仍生效)")
    parser.add_argument("--market-filter", type=int, default=int(TREND_RULES["use_market_filter"]), help="大盘MA20风控(1开0关)")
    parser.add_argument("--market-exit", type=int, default=int(TREND_RULES["market_exit"]),
                        help="大盘<MA20时全仓离场(1开0关, 叠加暂停买入降低beta回撤)")
    parser.add_argument("--gate-buffer", type=float, default=TREND_RULES["market_gate_buffer"],
                        help="闸门滞回带半宽: 跌破MA20*(1-b)才关, 站上MA20*(1+b)才开 (0=关闭滞回)")
    parser.add_argument("--gate-confirm", type=int, default=TREND_RULES["market_gate_confirm"],
                        help="闸门翻态需连续确认的交易日数 (1=当日翻转)")
    parser.add_argument("--gate-slots", type=str, default=TREND_RULES.get("market_gate_slots") or "",
                        help="分层限仓: '偏离度阈值:目标仓位数' 的逗号列表, 如 '0.02:3,0.00:2'; "
                             "空=保持二元开关(满仓或空仓)")
    parser.add_argument("--cooldown-days", type=int, default=None,
                        help="卖出后禁止重买同一只票的自然日数 (默认 TREND_RULES.stop_cooldown_days)")
    parser.add_argument("--cooldown-all", type=int, default=0,
                        help="1=所有卖出原因(含止盈/到期)都进入冷却, 用于压掉卖出即买回的摩擦")
    parser.add_argument("--max-bias-20d", type=float, default=TREND_RULES.get("buy_max_bias_20d"),
                        help="买入端 bias_20d 上界(0.30=偏离20日均线超30%%不买); "
                             "传 -1 表示关闭(等价于旧行为), 默认取 TREND_RULES.buy_max_bias_20d")
    parser.add_argument("--max-cum5", type=float, default=TREND_RULES.get("buy_max_cum5"),
                        help="买入端'近5日累计涨幅'上界(0.20=近5日涨超20%%不买); "
                             "传 -1 表示关闭。默认取 TREND_RULES.buy_max_cum5 (默认 None=关闭)")
    parser.add_argument("--model-breaker-map", type=str, default=None,
                        help="逐日熔断触发表(json, 由 scripts/gen_breaker_map.py 按生产口径生成); "
                             "省略 = 不启用熔断(保持历史行为)")
    parser.add_argument("--out-prefix", type=str, default=None,
                        help="输出前缀; 省略时写 logs/trend_backtest_summary.json 与 equity.png(生产产物), "
                             "指定后写 <prefix>_summary.json / <prefix>_equity.png, 用于对照实验不覆盖基线")
    parser.add_argument("--no-panel-cache", action="store_true",
                        help="关闭特征面板预取, 退回逐日查库(慢很多, 仅用于核对两种取数结果是否一致)")
    args = parser.parse_args()
    TRADE_SINK.clear()          # 同一进程内多次回测时避免明细累加
    GATE_STATS.clear()

    # kernels=1: 回测里的取数都是"少数几只票 / 少量日期"的小查询, 而 qlib 默认
    # kernels=6 + joblib_backend=multiprocessing, 每次 D.features 都要现拉 6 个进程
    # (每次 spawn 还要重新 import qlib, 单次开销几秒), 逐日跑 200 天就是几小时。
    # 串行只影响速度, 不影响任何数值; 且省掉多进程后, 单进程内反复跑多组参数也不会
    # 因为 __main__ 重入而报 "bootstrapping phase" 错误。
    qlib.init(provider_uri=str(DATA_PATH), region="cn", kernels=1)
    pred_path = Path(args.pred) if args.pred else TREND_SIGNAL_FILE
    if not Path(pred_path).exists():
        print(f"❌ 找不到信号文件: {pred_path}")
        return

    pred_df = pd.read_pickle(pred_path)
    if isinstance(pred_df.index, pd.MultiIndex):
        pred_df = pred_df.reset_index()
    pred_df["datetime"] = pd.to_datetime(pred_df["datetime"])
    pred_df["instrument"] = pred_df["instrument"].astype(str).str.upper()
    pred_df.set_index(["datetime", "instrument"], inplace=True)
    pred_df = pred_df.sort_index()

    print(f"信号范围: {pred_df.index.get_level_values('datetime').min()} ~ "
          f"{pred_df.index.get_level_values('datetime').max()}, 共 {len(pred_df)} 条")

    # 回测终点: 省略时跟随信号最后一天 + signal_max_age, 让最后一批仓位按规则走完。
    # (信号过期后不会再开新仓, 所以 end 设得再晚也只是空跑, 不会产生虚假交易)
    _sig_start = pd.Timestamp(pred_df.index.get_level_values("datetime").min())
    _sig_end = pd.Timestamp(pred_df.index.get_level_values("datetime").max())
    if args.end:
        backtest_end = args.end
    else:
        backtest_end = (_sig_end + pd.Timedelta(days=TREND_RULES["signal_max_age"])).strftime("%Y-%m-%d")
    # 不能超过行情日历末日: qlib 会用交易所日历把窗口补到 end, 多出来的日子是"全 0 收益",
    # 会把交易日数、日均换手、年化都稀释掉。
    _data_end = pd.Timestamp(D.calendar()[-1])
    if pd.Timestamp(backtest_end) > _data_end:
        print(f"ℹ️ 终点 {backtest_end} 超出行情末日, 收敛到 {_data_end.date()}")
        backtest_end = _data_end.strftime("%Y-%m-%d")
    if pd.Timestamp(args.start) < _sig_start:
        print(f"⚠️ 起点 {args.start} 早于信号起点 {_sig_start.date()}, 前段只会空跑(无信号)")
    if pd.Timestamp(backtest_end) > _sig_end + pd.Timedelta(days=TREND_RULES["signal_max_age"]):
        print(f"⚠️ 终点 {backtest_end} 距信号末日 {pd.Timestamp(_sig_end).date()} "
              f"超过 {TREND_RULES['signal_max_age']} 天, 后半段不会有买入")
    print(f"🗓 回测窗口: {args.start} ~ {backtest_end}")

    # ---- 特征面板预取: 逐日循环里只做内存切片, 不再每天查库(数值不变, 纯提速) ----
    _panel_start = (pd.Timestamp(args.start) - pd.Timedelta(days=10)).strftime("%Y-%m-%d")
    _panel = {} if args.no_panel_cache else _build_feature_panel(
        pred_df.index.get_level_values("instrument").unique(),
        _panel_start, backtest_end,
    )
    if _panel:
        print(f"⚡ 特征面板已预取: {len(_panel)} 个交易日 x "
              f"{len(pred_df.index.get_level_values('instrument').unique())} 只票 "
              f"({_panel_start} ~ {backtest_end})")
    _install_feature_cache(_panel)

    # 熔断触发表: 独立脚本按生产 model_breaker 同口径预生成, 回测只查表(零口径漂移)。
    _breaker_map = {}
    if args.model_breaker_map:
        import json as _jb
        with open(args.model_breaker_map, "r", encoding="utf-8") as _f:
            _braw = _jb.load(_f)
        _breaker_map = {r["date"]: bool(r["triggered"]) for r in _braw.get("days", [])}
        _nt = sum(1 for v in _breaker_map.values() if v)
        print(f"⛔ 熔断表已加载: {args.model_breaker_map} "
              f"({len(_breaker_map)} 个交易日, 其中触发 {_nt} 天, "
              f"滞后 {_braw.get('lag')} 日 / 滚动 {_braw.get('roll')} 日 / 连续 {_braw.get('need')} 日)")

    strategy_config = {
        "class": "TrendBacktestStrategy",
        "module_path": "__main__",
        "kwargs": {
            "signal": pred_df,
            "topk": args.topk,
            "max_positions": args.max_positions,
            "hold_days": args.hold_days,
            "stop_loss": args.stop_loss,
            "take_profit": args.take_profit,
            "trend_exit": bool(args.trend_exit),
            "trend_exit_ma": args.trend_exit_ma,
            "trend_exit_buffer": args.trend_exit_buffer,
            "trend_break_min_hold": args.trend_break_min_hold,
            "use_market_filter": bool(args.market_filter),
            "market_exit": bool(args.market_exit),
            "market_gate_buffer": args.gate_buffer,
            "market_gate_confirm": args.gate_confirm,
            "gate_slots": args.gate_slots,
            "model_breaker_map": _breaker_map,
            "cooldown_days": args.cooldown_days,
            "cooldown_all_exits": bool(args.cooldown_all),
            "min_price": TREND_RULES["min_price"],
            "signal_max_age": TREND_RULES["signal_max_age"],
            # -1 → None: 关闭上界, 便于对照旧行为
            "max_bias_20d": (None if args.max_bias_20d is not None and args.max_bias_20d < 0
                             else args.max_bias_20d),
            "max_cum5": (None if args.max_cum5 is not None and args.max_cum5 < 0
                         else args.max_cum5),
        },
    }
    executor_config = {
        "class": "SimulatorExecutor",
        "module_path": "qlib.backtest.executor",
        "kwargs": {"time_per_step": "day", "generate_portfolio_metrics": True},
    }

    print("🚀 开始回测...")
    report_dict, indicator_dict = backtest(
        start_time=args.start,
        end_time=backtest_end,
        strategy=strategy_config,
        executor=executor_config,
        benchmark="SH000300",
        account=1_000_000,
        exchange_kwargs={
            "freq": "day",
            "limit_threshold": 0.095,   # 涨跌停拒单(真实市场约束)
            # 无前视 + 收盘执行: 决策只用 asof(上一交易日)收盘数据, T日收盘成交。
            # 对比: "open"=次日开盘成交(追高开/卖低开, 对追涨不利), "close"=当日收盘成交。
            "deal_price": "close",
            "open_cost": 0.0005,
            "close_cost": 0.001,
        },
    )

    # ---------- 统计 ----------
    rd = report_dict["1day"]
    report_df = rd[0] if isinstance(rd, tuple) else rd
    cum = (1 + report_df["return"]).cumprod()
    total = cum.iloc[-1]
    n = len(report_df)
    annual = total ** (252 / n) - 1
    vol = report_df["return"].std() * np.sqrt(252)
    sharpe = (report_df["return"].mean() / report_df["return"].std()) * np.sqrt(252) if report_df["return"].std() > 0 else 0
    mdd = (cum / cum.cummax() - 1).min()

    # 基准: 直接用沪深300计算(不依赖 qlib indicator 内部结构)
    # 必须显式把日期设成索引: 原写法 reset_index 后用了 RangeIndex, 画图时 x 轴从 0 起算
    # (被当成 1970 年), 横轴被拉成半个世纪, 曲线缩成一条竖线。
    bench_cum = pd.Series(dtype=float)
    _bm = D.features(["SH000300"], ["$close"], start_time=report_df.index[0], end_time=report_df.index[-1])
    if _bm is not None and not _bm.empty:
        _bm = _bm.reset_index().sort_values("datetime")
        _bm["date"] = pd.to_datetime(_bm["datetime"]).dt.normalize()
        _br = _bm.set_index("date")["$close"].pct_change().dropna()
        bench_cum = (1 + _br).cumprod()

    print("\n" + "=" * 60)
    print(f"📊 趋势策略绩效 ({report_df.index[0]} ~ {report_df.index[-1]}, {n} 个交易日)")
    print("=" * 60)
    bm_total = bench_cum.iloc[-1] - 1 if len(bench_cum) > 1 else float("nan")
    print(f"  累计收益:   {total - 1:+.2%}   (基准 {bm_total:+.2%})")
    print(f"  年化收益:   {annual:+.2%}")
    print(f"  年化波动:   {vol:.2%}")
    print(f"  夏普比率:   {sharpe:.2f}")
    print(f"  最大回撤:   {mdd:.2%}")
    print(f"  日均换手:   {report_df['turnover'].mean():.4f}")
    cost = report_df["turnover"].mean() * (0.0005 + 0.001) * 252
    print(f"  年化成本:   ~{cost:.2%}")

    # ---------- 逐笔交易统计 (胜率 / 盈亏比 / 卖出原因分布) ----------
    if TRADE_SINK:
        _tdf = pd.DataFrame(TRADE_SINK)
        _p = _tdf["pnl"].astype(float)
        _win = _p > 0
        _avg_w = _p[_win].mean() if _win.any() else 0.0
        _avg_l = _p[~_win].mean() if (~_win).any() else 0.0
        _pf = (abs(_avg_w / _avg_l) if _avg_l else float("inf"))
        # 平均实际持有天数: hold_days 只是"最晚到期", 真正决定换手的是提前退出的频率
        _hd = (pd.to_datetime(_tdf["sell_date"]) - pd.to_datetime(_tdf["buy_date"])).dt.days
        print(f"\n🧾 交易统计: {len(_tdf)} 笔  胜率 {_win.mean():.1%}  "
              f"平均 {_p.mean():+.2%}  盈亏比 {_pf:.2f}  平均持有 {_hd.mean():.1f} 天")
        # 快速往返: 同一只票卖出后 3 天内又被买回 —— 纯手续费摩擦, 是换手率的主要来源之一
        _t = _tdf.sort_values(["code", "buy_date"]).copy()
        _prev_sell = _t.groupby("code")["sell_date"].shift()
        _gap = (pd.to_datetime(_t["buy_date"]) - pd.to_datetime(_prev_sell)).dt.days
        _rt = int((_gap <= 3).sum())
        print(f"     快速往返(卖出3日内买回同票): {_rt} 笔 / {len(_tdf)} 笔 "
              f"({_rt / len(_tdf):.0%})")
        _by = _tdf.groupby("reason")["pnl"].agg(["count", "mean"])
        for _r, _row in _by.sort_values("count", ascending=False).iterrows():
            print(f"     {_r:<8} {int(_row['count']):>3} 笔  平均 {_row['mean']:+.2%}")

    trend_exit_desc = (f"开(MA{args.trend_exit_ma}, 缓冲{args.trend_exit_buffer:.0%}, "
                       f"最短持有{args.trend_break_min_hold}日)" if args.trend_exit else "关")
    print(f"\n📈 配置: topk={args.topk} 持仓上限={args.max_positions} 持有={args.hold_days}日 "
          f"止损={args.stop_loss:+.0%} 止盈={args.take_profit:+.0%} "
          f"趋势破坏退出={trend_exit_desc} "
          f"MA20风控={'开' if args.market_filter else '关'}"
          f"{' + 全仓离场' if args.market_exit else ''} "
          f"闸门滞回={args.gate_buffer:.1%}/确认{args.gate_confirm}日"
          f"{' 分层限仓=' + args.gate_slots if args.gate_slots else ''}")

    # 月度收益
    monthly = report_df["return"].resample("ME").apply(lambda x: (1 + x).prod() - 1)
    print("\n📅 月度收益:")
    for m, r in monthly.items():
        print(f"  {m.strftime('%Y-%m')}: {'🟢' if r > 0 else '🔴'} {r:+.2%}")

    # 极端日
    print("\n⚠️ 极端日:")
    print(f"  最佳: {report_df['return'].idxmax()} +{report_df['return'].max():.2%}")
    print(f"  最差: {report_df['return'].idxmin()} {report_df['return'].min():.2%}")

    # ---------- 保存回测绩效摘要 (供每日 predict 邮件展示) ----------
    import json as _json

    # 注意 np.float64 不是 float 的实例, 不能写 isinstance(x, float) —— 否则基准永远存成 null
    _bm_total = float(bm_total) if (bm_total is not None and pd.notna(bm_total)) else None
    summary = {
        "generated_at": pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S'),
        "window": {
            "start": report_df.index[0].strftime('%Y-%m-%d'),
            "end": report_df.index[-1].strftime('%Y-%m-%d'),
            "days": n,
        },
        "config": {
            "topk": args.topk,
            "max_positions": args.max_positions,
            "hold_days": args.hold_days,
            "stop_loss": args.stop_loss,
            "take_profit": args.take_profit,
            "trend_exit": bool(args.trend_exit),
            "trend_exit_ma": args.trend_exit_ma,
            "trend_exit_buffer": args.trend_exit_buffer,
            "trend_break_min_hold": args.trend_break_min_hold,
            "use_market_filter": bool(args.market_filter),
            "market_exit": bool(args.market_exit),
            "market_gate_buffer": args.gate_buffer,
            "market_gate_confirm": args.gate_confirm,
            "gate_slots": args.gate_slots,
            "model_breaker": bool(_breaker_map),
            "model_breaker_days": int(GATE_STATS.get("breaker_days", 0)),
            "max_bias_20d": args.max_bias_20d,
            "max_cum5": args.max_cum5,
        },
        "stats": {
            "cum_return": float(total - 1),
            "annual": float(annual),
            "vol": float(vol),
            "sharpe": float(sharpe),
            "mdd": float(mdd),
            "turnover": float(report_df['turnover'].mean()),
            "trades": int(len(_tdf)) if TRADE_SINK else 0,
            "win_rate": float(_win.mean()) if TRADE_SINK else None,
            "avg_pnl": float(_p.mean()) if TRADE_SINK else None,
            "gate_flips": int(GATE_STATS.get("flips", 0)),
        },
        "benchmark_cum": _bm_total,
        "monthly": [
            {"month": m.strftime('%Y-%m'), "return": float(r)}
            for m, r in monthly.items()
        ],
    }
    # 输出路径: 默认写生产产物; 指定 --out-prefix 时旁路写, 用于对照实验不覆盖基线
    if args.out_prefix:
        _out_base = Path(args.out_prefix)
        _out_base.parent.mkdir(parents=True, exist_ok=True)
        _out_json = Path(f"{_out_base}_summary.json")
        _out_png = Path(f"{_out_base}_equity.png")
    else:
        _out_json = TREND_BACKTEST_SUMMARY
        _out_png = TREND_BACKTEST_SUMMARY.parent / "trend_backtest_equity.png"
    _out_json.parent.mkdir(parents=True, exist_ok=True)
    with open(str(_out_json), 'w', encoding='utf-8') as f:
        _json.dump(summary, f, ensure_ascii=False, indent=2)
    print(f"\n💾 回测绩效摘要已保存: {_out_json}")

    # 画图
    fig, (ax, ax2) = plt.subplots(2, 1, figsize=(11, 6.5), sharex=True,
                                  gridspec_kw={"height_ratios": [3, 1]})
    ax.plot(cum.index, cum.values, label="Trend Strategy", lw=1.5, color="#c0392b")
    if len(bench_cum) > 1:
        ax.plot(bench_cum.index, bench_cum.values, label="Benchmark (HS300)",
                lw=1.2, alpha=0.8, color="#7f8c8d")
    ax.axhline(1.0, color="#888", lw=0.8, ls="--")
    ax.set_title(f"Trend Strategy — Cumulative Return  "
                 f"({report_df.index[0].date()} ~ {report_df.index[-1].date()}, "
                 f"{total - 1:+.2%} vs HS300 {bm_total:+.2%})", fontsize=11)
    ax.legend(loc="upper left")
    ax.grid(True, alpha=0.3)

    # 回撤子图: 直接看"最大回撤发生在哪一段", 比只有一个 -15.32% 的数字有用
    dd = (cum / cum.cummax() - 1) * 100
    ax2.fill_between(dd.index, dd.values, 0, color="#e74c3c", alpha=0.35)
    ax2.plot(dd.index, dd.values, color="#c0392b", lw=0.9)
    ax2.set_ylabel("Drawdown %")
    ax2.grid(True, alpha=0.3)
    ax2.set_ylim(dd.min() * 1.15, 2)

    # 曲线与摘要放同一目录 (logs/): 原先的 BASE_DIR 在去 sys.path hack 时已删除, 会 NameError
    out_png = _out_png
    out_png.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(out_png, dpi=120)
    print(f"\n💾 净值曲线已保存: {out_png}")


if __name__ == "__main__":
    main()
