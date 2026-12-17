"""日度 PIT universe 构建（CONTRACTS.md §3.1）。

输出列（顺序固定）：
date, instrument, in_universe, is_st, is_suspended, is_limit_up, is_limit_down,
is_one_word_board, list_days, amount_20d, real_close, adv_rank, cluster_id

- 只输出 ``all.txt`` 起止日范围内（alive）的行：上市前/退市后不出现。
- ``date`` 以 ISO 字符串 ``YYYY-MM-DD`` 存储（与 CONTRACTS §2 trade_date 口径一致）。
- ``instrument`` 以 dictionary/categorical 存储；``cluster_id`` 为静态行业编号（非 PIT）。
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import numpy as np
import pandas as pd

from ..common import paths
from ..common.calendar import FORMAL_END, FORMAL_START, TradingCalendar
from ..common.config import config_hash, load_config
from ..common.manifest import sha256_file, write_manifest
from . import bin_reader
from .tradability import MarketData, TradabilityResult, compute_tradability_matrices

UNIVERSE_COLUMNS = [
    "date",
    "instrument",
    "in_universe",
    "is_st",
    "is_suspended",
    "is_limit_up",
    "is_limit_down",
    "is_one_word_board",
    "list_days",
    "amount_20d",
    "real_close",
    "adv_rank",
    "cluster_id",
]


WARMUP_DAYS = 40


def load_market_data(
    start: str = FORMAL_START,
    end: str = FORMAL_END,
    calendar: Optional[TradingCalendar] = None,
    warmup_days: int = WARMUP_DAYS,
) -> MarketData:
    """读取 [start, end] 窗口的主板矩阵（只读原始 bin / ST 日历 / all.txt）。

    会在 start 之前多读 ``warmup_days`` 个交易日作为预热（供 20 日均额/前收参考价使用），
    ``MarketData.output_start_idx`` 标记正式输出的起始全局下标。
    """
    cal = calendar if calendar is not None else TradingCalendar.load()
    i0_out, i1 = cal.range_indices(start, end)
    i0 = max(0, i0_out - int(warmup_days))
    dates = cal.dates[i0 : i1 + 1]

    inst_df = bin_reader.load_main_board_instruments()
    inst_df = inst_df[(inst_df["start"] <= end) & (inst_df["end"] >= dates[0])]
    inst_df = inst_df.sort_values("instrument").reset_index(drop=True)
    instruments = inst_df["instrument"].tolist()

    fields = {f: bin_reader.load_field_matrix(instruments, f, i0, i1) for f in bin_reader.PRICE_FIELDS}

    date_gidx = np.arange(i0, i1 + 1, dtype=np.int64)
    start_gidx = np.array([cal.position(s) for s in inst_df["start"]], dtype=np.int64)
    end_gidx = np.array([cal.position(e) for e in inst_df["end"]], dtype=np.int64)
    alive = (date_gidx[:, None] >= start_gidx[None, :]) & (date_gidx[:, None] <= end_gidx[None, :])

    st_cal = bin_reader.load_st_calendar()
    is_st = bin_reader.build_st_matrix(st_cal, instruments, dates)

    return MarketData(
        dates=dates,
        instruments=instruments,
        open=fields["open"],
        high=fields["high"],
        low=fields["low"],
        close=fields["close"],
        volume=fields["volume"],
        amount=fields["amount"],
        factor=fields["factor"],
        alive=alive,
        is_st=is_st,
        date_global_idx=date_gidx,
        list_start_idx=start_gidx,
        output_start_idx=i0_out,
    )


def output_alive_mask(md: MarketData) -> np.ndarray:
    """输出窗口内（排除预热段）的 alive 掩码。"""
    mask = md.alive.copy()
    if md.output_start_idx is not None:
        mask &= md.date_global_idx[:, None] >= int(md.output_start_idx)
    return mask


def build_universe_with_context(
    start: str = FORMAL_START,
    end: str = FORMAL_END,
    cfg: Optional[Dict[str, Any]] = None,
    calendar: Optional[TradingCalendar] = None,
) -> Tuple[pd.DataFrame, MarketData, TradabilityResult, np.ndarray, Dict[str, int], int]:
    """返回 (universe_df, market_data, tradability, cluster_ids, industry_map, missing_industry)。"""
    config = cfg if cfg is not None else load_config()
    md = load_market_data(start, end, calendar=calendar)
    trad = compute_tradability_matrices(md, config)

    stock_basic = bin_reader.load_stock_basic()
    cluster_ids, cmap, missing_industry = bin_reader.instrument_cluster_ids(md.instruments, stock_basic)

    i_idx, j_idx = np.nonzero(output_alive_mask(md))  # C 序：date 升序、instrument 升序
    dates_arr = np.asarray(list(md.dates), dtype=object)

    df = pd.DataFrame(
        {
            "date": dates_arr[i_idx],
            "instrument": pd.Categorical.from_codes(j_idx, categories=list(md.instruments), ordered=True),
            "in_universe": trad.in_universe[i_idx, j_idx].astype(bool),
            "is_st": md.is_st[i_idx, j_idx].astype(bool),
            "is_suspended": trad.is_suspended[i_idx, j_idx].astype(bool),
            "is_limit_up": trad.is_limit_up[i_idx, j_idx].astype(bool),
            "is_limit_down": trad.is_limit_down[i_idx, j_idx].astype(bool),
            "is_one_word_board": trad.is_one_word_board[i_idx, j_idx].astype(bool),
            "list_days": trad.list_days[i_idx, j_idx].astype(np.int32),
            "amount_20d": trad.amount_20d[i_idx, j_idx].astype(np.float32),
            "real_close": trad.real_close[i_idx, j_idx].astype(np.float32),
            "adv_rank": trad.adv_rank[i_idx, j_idx].astype(np.float32),
            "cluster_id": cluster_ids[j_idx].astype(np.int16),
        },
        copy=False,
    )
    return df, md, trad, cluster_ids, cmap, missing_industry


def build_daily_universe(
    start: str = FORMAL_START,
    end: str = FORMAL_END,
    cfg: Optional[Dict[str, Any]] = None,
    calendar: Optional[TradingCalendar] = None,
) -> pd.DataFrame:
    """契约入口：日期区间 → daily_universe 长表（CONTRACTS §3.1 / §4）。"""
    df, *_ = build_universe_with_context(start, end, cfg=cfg, calendar=calendar)
    return df


def write_universe(
    df: pd.DataFrame,
    out_dir: Path = paths.UNIVERSE_DIR,
    *,
    start: str = FORMAL_START,
    end: str = FORMAL_END,
    cfg: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """写 daily_universe.parquet + manifest.json，返回摘要信息。"""
    out = paths.ensure_dir(Path(out_dir))
    pq_path = out / "daily_universe.parquet"
    df.to_parquet(
        pq_path,
        engine="pyarrow",
        compression="zstd",
        index=False,
        row_group_size=1_000_000,
    )
    size_bytes = pq_path.stat().st_size
    summary = {
        "rows": int(len(df)),
        "in_universe_rows": int(df["in_universe"].sum()),
        "trading_days": int(df["date"].nunique()),
        "instruments": int(df["instrument"].nunique()),
        "data_min_date": str(df["date"].min()),
        "data_max_date": str(df["date"].max()),
        "parquet_bytes": int(size_bytes),
        "parquet_sha256": sha256_file(pq_path),
    }
    config = cfg if cfg is not None else load_config()
    write_manifest(
        out,
        data_max_date=summary["data_max_date"],
        rows=summary["rows"],
        config_hash=config_hash(config),
        notes=(
            "T01 daily_universe: main-board PIT universe; filters = non-ST, list_days>=250, "
            "not suspended, adv_rank>=0.40, real_close in [3,50]; amount_20d/adv_rank use real turnover "
            "(amount/factor, thousand CNY); static industry cluster (non-PIT); date stored as YYYY-MM-DD string"
        ),
        extra={"start": start, "end": end, **summary},
    )
    return summary


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Build T01 daily_universe.parquet")
    parser.add_argument("--start", default=FORMAL_START)
    parser.add_argument("--end", default=FORMAL_END)
    parser.add_argument("--out", default=str(paths.UNIVERSE_DIR))
    parser.add_argument("--no-write", action="store_true", help="只构建并打印摘要，不写产物")
    args = parser.parse_args(argv)

    t0 = time.time()
    cfg = load_config()
    df, md, trad, cluster_ids, cmap, missing_industry = build_universe_with_context(
        args.start, args.end, cfg=cfg
    )
    t_build = time.time() - t0
    if args.no_write:
        summary = {
            "rows": int(len(df)),
            "in_universe_rows": int(df["in_universe"].sum()),
            "trading_days": int(df["date"].nunique()),
            "instruments": int(df["instrument"].nunique()),
            "data_min_date": str(df["date"].min()),
            "data_max_date": str(df["date"].max()),
        }
    else:
        summary = write_universe(df, Path(args.out), start=args.start, end=args.end, cfg=cfg)
    summary["build_seconds"] = round(t_build, 2)
    summary["total_seconds"] = round(time.time() - t0, 2)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
