"""可交易性口径：真实价、复权收益、停牌、涨跌停、一字板、上市天数、流动性分位。

口径（CONTRACTS.md §2/§3.1 + T01 任务卡；数据驱动修正见 handoffs/T01.md）：

- ``real_close = close / factor``（真实价；价格门槛/整手/涨跌停价用真实价）。
- ``ret_real = (close_t / close_{t-1}) * (factor_{t-1} / factor_t) - 1``（真实价变化，
  含除权缺口；仅作参考，**不用于判涨跌停**）。
- ``ret_adj = close_t / close_{t-1} - 1``（复权收益 = 真实价 / 除权参考价 - 1 = 交易所
  涨跌幅口径；除权除息日自动对齐，**用于判涨跌停/一字板**）。
  ``close_{t-1}`` 取上一可成交日收盘（停牌日 close 为 NaN 时向前沿用最后有效值，仅用于
  计算参考价，不用于交易）。
- 停牌：``alive & (close is NaN | volume is NaN | volume == 0)``。
- 涨跌停：主板 10%；ST 5%（2026-07-06 前）/ 10%（2026-07-06 起，数据驱动发现）。
  判定带：``limit_pct - tol <= |ret_adj| <= limit_pct + excess_cap``，
  ``tol=0.002``（任务卡 0.2% 舍入余量），``excess_cap=0.01``（超过涨跌幅限制的交易日
  属于无涨跌幅限制情形，如重整复牌首日，不标涨跌停）；上市前
  ``new_listing_no_limit_days=5`` 个交易日不设涨跌幅（不标涨跌停）。
- 一字板：``is_limit_up`` 且 open≈high≈low≈close（相对极差 ≤ ``one_word_tolerance``）
  且 ``ret_adj > 0.05``（任务卡字面口径；ST 边界见数据质量报告）。
- 上市天数：``all.txt`` 首日按交易日历计（首日=1），优先于 ``stock_basic.list_date``。
- 流动性：``amount_20d`` = 20 日滚动均额（**真实成交额** = ``amount / factor``，千元；
  窗口内至少 ``adv_min_periods=15`` 个有效值）；
  ``adv_rank`` = 当日「在场且非停牌且 amount_20d 有效」的主板截面分位（0–1）。
- ``in_universe`` = 主板 & 非 ST & list_days>=250 & 非停牌 & adv_rank>=0.40 & 3<=real_close<=50。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Optional, Sequence

import numpy as np
import pandas as pd

from ..common.config import DEFAULT_CONFIG


@dataclass
class MarketData:
    """按交易日历对齐的矩阵容器（T 日 × N 票，float32 / bool）。"""

    dates: Sequence[str]  # (T,)
    instruments: Sequence[str]  # (N,)
    open: np.ndarray
    high: np.ndarray
    low: np.ndarray
    close: np.ndarray
    volume: np.ndarray
    amount: np.ndarray
    factor: np.ndarray
    alive: np.ndarray  # (T, N) bool：start <= date <= end（all.txt）
    is_st: np.ndarray  # (T, N) bool：PIT ST
    date_global_idx: np.ndarray  # (T,) int64：窗口日期在全局日历中的下标
    list_start_idx: np.ndarray  # (N,) int64：all.txt 首日的全局日历下标
    output_start_idx: Optional[int] = None  # 若含预热段，输出从该全局下标（含）开始


@dataclass
class TradabilityResult:
    real_close: np.ndarray  # (T, N) float32：close/factor
    ret_real: np.ndarray  # (T, N) float32：真实价变化（含除权缺口，参考用）
    ret_adj: np.ndarray  # (T, N) float32：复权收益 = 交易所涨跌幅口径
    is_suspended: np.ndarray  # (T, N) bool
    is_limit_up: np.ndarray  # (T, N) bool
    is_limit_down: np.ndarray  # (T, N) bool
    is_one_word_board: np.ndarray  # (T, N) bool
    list_days: np.ndarray  # (T, N) int32
    amount_20d: np.ndarray  # (T, N) float32
    adv_rank: np.ndarray  # (T, N) float32
    in_universe: np.ndarray  # (T, N) bool


def _uni_cfg(cfg: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    base = DEFAULT_CONFIG["universe"].copy()
    if cfg is not None:
        base.update(cfg.get("universe", {}))
    return base


def _ffill_shift(mat: np.ndarray) -> np.ndarray:
    """沿时间轴向前填充后取上一行（用于停牌后的参考价）；列内首个有效值之前保持 NaN。"""
    t_len, n_len = mat.shape
    idx = np.where(np.isfinite(mat), np.arange(t_len, dtype=np.int32)[:, None], np.int32(0))
    np.maximum.accumulate(idx, axis=0, out=idx)
    filled = mat[idx, np.arange(n_len, dtype=np.int32)[None, :]]
    out = np.full((t_len, n_len), np.nan, dtype=np.float32)
    if t_len > 1:
        out[1:] = filled[:-1]
    del idx, filled
    return out


def limit_pct_matrix(
    is_st: np.ndarray,
    dates: Sequence[str],
    cfg: Optional[Dict[str, Any]] = None,
) -> np.ndarray:
    """逐日逐票涨跌幅限制：主板 10%；ST 在 st_limit_change_date 前 5%、之后 10%。"""
    c = _uni_cfg(cfg)
    change_date = str(c.get("st_limit_change_date", "2026-07-06"))
    after = np.asarray([str(d) >= change_date for d in dates], dtype=bool)[:, None]
    st_before = float(c["st_limit_pct_before"])
    st_after = float(c["st_limit_pct_after"])
    main = float(c["limit_pct_main"])
    st_pct = np.where(after, st_after, st_before).astype(np.float32)
    return np.where(is_st, st_pct, np.float32(main)).astype(np.float32)


def compute_tradability_matrices(
    md: MarketData,
    cfg: Optional[Dict[str, Any]] = None,
) -> TradabilityResult:
    """核心矩阵实现（universe / quality 使用）。"""
    c = _uni_cfg(cfg)
    alive = md.alive

    with np.errstate(divide="ignore", invalid="ignore"):
        real_close = np.where(alive & (md.factor > 0), md.close / md.factor, np.nan).astype(np.float32)

    # ---- 参考价：上一可成交日收盘 / 复权因子（停牌日 NaN 向前沿用，仅用于算参考价）----
    prev_close = _ffill_shift(md.close)
    prev_factor = _ffill_shift(md.factor)
    with np.errstate(divide="ignore", invalid="ignore"):
        ret_real = (md.close / prev_close) * (prev_factor / md.factor) - 1.0
        ret_adj = md.close / prev_close - 1.0
    ok_ret = alive & (md.factor > 0) & np.isfinite(prev_close) & (prev_close > 0)
    ret_real = np.where(ok_ret, ret_real, np.nan).astype(np.float32)
    ret_adj = np.where(ok_ret, ret_adj, np.nan).astype(np.float32)

    # ---- 停牌 ----
    is_suspended = alive & (
        ~np.isfinite(md.close) | ~np.isfinite(md.volume) | (np.nan_to_num(md.volume, nan=1.0) == 0)
    )

    # ---- 上市天数（all.txt 首日 = 1）----
    list_days = (md.date_global_idx[:, None] - md.list_start_idx[None, :] + 1).astype(np.int32)
    list_days = np.where(alive, list_days, 0).astype(np.int32)

    # ---- 涨跌停（复权收益口径 = 交易所涨跌幅 vs 除权参考价）----
    limit_pct = limit_pct_matrix(md.is_st, md.dates, cfg)
    tol = float(c["limit_tolerance"])
    excess = float(c["limit_excess_cap"])
    no_limit = list_days <= int(c["new_listing_no_limit_days"])
    has_ret = alive & ~is_suspended & np.isfinite(ret_adj)
    is_limit_up = has_ret & ~no_limit & (ret_adj >= (limit_pct - tol)) & (ret_adj <= (limit_pct + excess))
    is_limit_down = has_ret & ~no_limit & (ret_adj <= -(limit_pct - tol)) & (ret_adj >= -(limit_pct + excess))

    # ---- 一字板：涨停 + OHLC 几乎相等 + 涨幅 > 5% ----
    hi4 = np.maximum(np.maximum(md.open, md.high), np.maximum(md.low, md.close))
    lo4 = np.minimum(np.minimum(md.open, md.high), np.minimum(md.low, md.close))
    with np.errstate(invalid="ignore"):
        flat = np.isfinite(lo4) & (lo4 > 0) & ((hi4 - lo4) <= float(c["one_word_tolerance"]) * lo4)
    is_one_word_board = is_limit_up & flat & (ret_adj > 0.05)
    del hi4, lo4, flat, prev_close, prev_factor

    # ---- 流动性 ----
    # 真实成交额（千元）：bin 的 amount 与 close/vwap 同为复权口径，须除以 factor 还原为真实金额
    amt = np.where(alive & (md.factor > 0), md.amount / md.factor, np.nan).astype(np.float32)
    amount_20d = (
        pd.DataFrame(amt)
        .rolling(int(c["adv_window"]), min_periods=int(c["adv_min_periods"]))
        .mean()
        .to_numpy(dtype=np.float32)
    )
    rank_input = np.where(alive & ~is_suspended & np.isfinite(amount_20d), amount_20d, np.nan)
    adv_rank = (
        pd.DataFrame(rank_input).rank(axis=1, pct=True, method="average").to_numpy(dtype=np.float32)
    )
    del amt, rank_input

    # ---- 合格池 ----
    in_universe = (
        alive
        & ~md.is_st
        & (list_days >= int(c["min_list_days"]))
        & ~is_suspended
        & np.isfinite(real_close)
        & (real_close >= float(c["real_price_min"]))
        & (real_close <= float(c["real_price_max"]))
        & np.isfinite(adv_rank)
        & (adv_rank >= float(c["min_adv_rank"]))
    )

    return TradabilityResult(
        real_close=real_close,
        ret_real=ret_real,
        ret_adj=ret_adj,
        is_suspended=is_suspended,
        is_limit_up=is_limit_up,
        is_limit_down=is_limit_down,
        is_one_word_board=is_one_word_board,
        list_days=list_days,
        amount_20d=amount_20d,
        adv_rank=adv_rank,
        in_universe=in_universe,
    )


def compute_tradability(
    df: pd.DataFrame,
    calendar: Optional[Sequence[str]] = None,
    cfg: Optional[Dict[str, Any]] = None,
) -> pd.DataFrame:
    """长表 API（CONTRACTS §4 约定名）。

    输入列：``date, instrument, open, high, low, close, volume, amount, factor``，
    可选 ``is_st``（默认 False）、``list_date``（上市首日，默认取该票在输入中的最早日期）。
    ``calendar`` 为完整交易日列表（用于 list_days；缺省用输入中的日期集合）。
    返回原表 + 可交易性标志列（保持输入行顺序）。
    """
    need = ["date", "instrument", "open", "high", "low", "close", "volume", "amount", "factor"]
    missing = [k for k in need if k not in df.columns]
    if missing:
        raise ValueError(f"missing columns: {missing}")
    d = df.copy()
    d["date"] = d["date"].astype(str)
    d["instrument"] = d["instrument"].astype(str)
    dates = sorted(set(d["date"])) if calendar is None else list(calendar)
    cal_index = {dt: i for i, dt in enumerate(dates)}
    instruments = sorted(set(d["instrument"]))
    inst_index = {inst: j for j, inst in enumerate(instruments)}
    t_len, n_len = len(dates), len(instruments)

    row_i = d["date"].map(cal_index).to_numpy()
    col_j = d["instrument"].map(inst_index).to_numpy()

    def _pivot(col: str) -> np.ndarray:
        mat = np.full((t_len, n_len), np.nan, dtype=np.float32)
        mat[row_i, col_j] = d[col].to_numpy(dtype=np.float32)
        return mat

    alive = np.zeros((t_len, n_len), dtype=bool)
    alive[row_i, col_j] = True
    is_st = np.zeros((t_len, n_len), dtype=bool)
    if "is_st" in d.columns:
        is_st[row_i, col_j] = d["is_st"].fillna(False).astype(bool).to_numpy()
    list_start_idx = np.zeros(n_len, dtype=np.int64)
    if "list_date" in d.columns:
        first = d.groupby("instrument")["list_date"].first()
        for inst, ld in first.items():
            pos = cal_index.get(str(ld))
            if pos is None:
                pos = int(np.searchsorted(dates, str(ld), side="left"))
            list_start_idx[inst_index[inst]] = pos
    else:
        first = d.groupby("instrument")["date"].min()
        for inst, dt in first.items():
            list_start_idx[inst_index[inst]] = cal_index[str(dt)]

    md = MarketData(
        dates=dates,
        instruments=instruments,
        open=_pivot("open"),
        high=_pivot("high"),
        low=_pivot("low"),
        close=_pivot("close"),
        volume=_pivot("volume"),
        amount=_pivot("amount"),
        factor=_pivot("factor"),
        alive=alive,
        is_st=is_st,
        date_global_idx=np.arange(t_len, dtype=np.int64),
        list_start_idx=list_start_idx,
    )
    res = compute_tradability_matrices(md, cfg)

    out = d.copy()
    out["real_close"] = res.real_close[row_i, col_j]
    out["ret_real"] = res.ret_real[row_i, col_j]
    out["ret_adj"] = res.ret_adj[row_i, col_j]
    out["is_suspended"] = res.is_suspended[row_i, col_j]
    out["is_limit_up"] = res.is_limit_up[row_i, col_j]
    out["is_limit_down"] = res.is_limit_down[row_i, col_j]
    out["is_one_word_board"] = res.is_one_word_board[row_i, col_j]
    out["list_days"] = res.list_days[row_i, col_j]
    out["amount_20d"] = res.amount_20d[row_i, col_j]
    out["adv_rank"] = res.adv_rank[row_i, col_j]
    out["in_universe"] = res.in_universe[row_i, col_j]
    return out
