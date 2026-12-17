"""qlib bin 原始数据读取（只读；不依赖 qlib 表达式引擎）。

qlib bin 文件格式：4 字节 little-endian float32 起始日历下标 + 若干 float32 值。
数组按 ``calendars/day.txt`` 的全局交易日顺序对齐。
"""
from __future__ import annotations

import re
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from ..common import paths

# 主板：SH600/601/603/605 + SZ000/001/002/003；排除 300/301/688/689/8xx/920/BJ 与指数
MAIN_BOARD_RE = re.compile(r"^(SH60\d{4}|SZ00\d{4})$")

PRICE_FIELDS: Tuple[str, ...] = ("open", "high", "low", "close", "volume", "amount", "factor")
ALL_FIELDS: Tuple[str, ...] = (
    "open", "high", "low", "close", "volume", "amount", "factor", "vwap", "adjclose", "change",
)


def is_main_board_code(inst: str) -> bool:
    """主板代码判断（契约格式 SH600000 / SZ000001）。"""
    return bool(MAIN_BOARD_RE.match(str(inst)))


def load_all_instruments(path: Optional[Path] = None) -> pd.DataFrame:
    """读取 instruments/all.txt → DataFrame[instrument, start, end]。"""
    p = paths.QLIB_INSTRUMENTS if path is None else Path(path)
    rows: List[Tuple[str, str, str]] = []
    for line in p.read_text(encoding="utf-8").splitlines():
        parts = line.strip().split("\t")
        if len(parts) >= 3 and parts[0]:
            rows.append((parts[0], parts[1], parts[2]))
    df = pd.DataFrame(rows, columns=["instrument", "start", "end"])
    return df


def load_main_board_instruments(path: Optional[Path] = None) -> pd.DataFrame:
    """主板标的表（按代码过滤），保留 all.txt 的起止日。"""
    df = load_all_instruments(path)
    df = df[df["instrument"].map(is_main_board_code)].reset_index(drop=True)
    return df


def read_bin_file(path: Path) -> Tuple[int, np.ndarray]:
    """读单个 .day.bin → (全局起始下标, float32 值数组)。"""
    raw = Path(path).read_bytes()
    if len(raw) < 4:
        return 0, np.empty(0, dtype=np.float32)
    start = int(np.frombuffer(raw[:4], dtype="<f4")[0])
    vals = np.frombuffer(raw[4:], dtype="<f4")
    return start, vals


def load_field_matrix(
    instruments: Sequence[str],
    field: str,
    i0: int,
    i1: int,
) -> np.ndarray:
    """把 ``field`` 读成 (T, N) float32 矩阵，对齐全局日历 [i0, i1]（闭区间）。

    超出单只票 bin 范围的位置保持 NaN。
    """
    if field not in ALL_FIELDS:
        raise ValueError(f"unknown field: {field}")
    n_rows = i1 - i0 + 1
    out = np.full((n_rows, len(instruments)), np.nan, dtype=np.float32)
    feat_root = paths.QLIB_FEATURES
    for j, inst in enumerate(instruments):
        fpath = feat_root / str(inst).lower() / f"{field}.day.bin"
        if not fpath.exists():
            continue
        s, vals = read_bin_file(fpath)
        n = len(vals)
        if n == 0:
            continue
        lo = max(i0, s)
        hi = min(i1, s + n - 1)
        if hi >= lo:
            out[lo - i0 : hi - i0 + 1, j] = vals[lo - s : hi - s + 1]
    return out


# ---- ST 日历 ----
def load_st_calendar() -> pd.DataFrame:
    """读取 PIT ST 日历（唯一事实源）：symbol, name, start_date, end_date。"""
    df = pd.read_parquet(paths.ST_CALENDAR)
    df["symbol"] = df["symbol"].astype(str)
    df["start_date"] = df["start_date"].astype(str)
    df["end_date"] = df["end_date"].where(df["end_date"].notna(), None)
    df["end_date"] = df["end_date"].map(lambda x: str(x) if x is not None else None)
    return df


def build_st_matrix(
    st_calendar: pd.DataFrame,
    instruments: Sequence[str],
    dates: Sequence[str],
) -> np.ndarray:
    """ST 日历 → (T, N) bool 矩阵。``start_date <= date <= end_date``（end 为空表示持续）。"""
    t_len, n_len = len(dates), len(instruments)
    out = np.zeros((t_len, n_len), dtype=bool)
    if t_len == 0 or n_len == 0:
        return out
    date_arr = np.asarray(list(dates), dtype=object)
    col_of = {inst: j for j, inst in enumerate(instruments)}
    for row in st_calendar.itertuples(index=False):
        j = col_of.get(row.symbol)
        if j is None:
            continue
        i0 = int(np.searchsorted(date_arr, row.start_date, side="left"))
        end = row.end_date if row.end_date is not None else str(dates[-1])
        i1 = int(np.searchsorted(date_arr, end, side="right")) - 1
        if i1 < i0:
            continue
        i0 = max(i0, 0)
        i1 = min(i1, t_len - 1)
        out[i0 : i1 + 1, j] = True
    return out


# ---- 股票基础资料 / 行业簇 ----
def ts_to_qlib_code(ts_code: str) -> str:
    """Tushare 风格 ``600000.SH`` → qlib 风格 ``SH600000``。"""
    s = str(ts_code).strip()
    if "." in s:
        code, exch = s.split(".", 1)
        return f"{exch.upper()}{code}"
    return s.upper()


def load_stock_basic(path: Optional[Path] = None) -> pd.DataFrame:
    p = paths.STOCK_BASIC if path is None else Path(path)
    df = pd.read_csv(p, encoding="utf-8-sig", dtype=str)
    df["instrument"] = df["ts_code"].map(ts_to_qlib_code)
    for col in ("industry", "list_date", "name", "market"):
        if col not in df.columns:
            df[col] = None
    df["industry"] = df["industry"].fillna("").str.strip().replace("", None)
    return df


def build_cluster_map(stock_basic: pd.DataFrame) -> Dict[str, int]:
    """静态行业 → 稳定整数 id（行业名排序编号）；缺失行业不在映射内（调用方填 -1）。"""
    inds = sorted({x for x in stock_basic["industry"].dropna().unique() if str(x)})
    return {ind: i for i, ind in enumerate(inds)}


def instrument_cluster_ids(
    instruments: Sequence[str],
    stock_basic: Optional[pd.DataFrame] = None,
) -> Tuple[np.ndarray, Dict[str, int], int]:
    """返回 (每只票的 cluster_id int16 数组, 行业→id 映射, 缺失行业票数)。缺失 = -1。"""
    sb = stock_basic if stock_basic is not None else load_stock_basic()
    cmap = build_cluster_map(sb)
    ind_of = dict(zip(sb["instrument"], sb["industry"]))
    out = np.full(len(instruments), -1, dtype=np.int16)
    missing = 0
    for j, inst in enumerate(instruments):
        ind = ind_of.get(str(inst))
        if ind is None:
            missing += 1
        else:
            out[j] = cmap[str(ind)]
    return out, cmap, missing
