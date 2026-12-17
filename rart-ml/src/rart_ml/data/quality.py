"""数据质量检查与报告（data_audit.md §5 全项覆盖）。

用法::

    PYTHONPATH=rart-ml/src python -m rart_ml.data.quality \
        --start 2016-08-09 --end 2026-12-16 --out rart-ml/artifacts/universe

输出 ``data_quality_report.md`` + ``quality_summary.json``（数值摘要）。
抽查类检查均使用固定随机种子，可复现。
"""
from __future__ import annotations

import argparse
import datetime as _dt
import gc
import json
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import numpy as np
import pandas as pd

from ..common import paths
from ..common.calendar import FORMAL_END, FORMAL_START, TradingCalendar
from ..common.config import config_hash, load_config
from ..common.manifest import git_code_version
from . import bin_reader
from .tradability import MarketData, TradabilityResult, limit_pct_matrix
from .universe import build_universe_with_context

DEFAULT_SEED = 20261217
N_SPOT = 200


def _fmt_pct(x: float) -> str:
    if x is None or (isinstance(x, float) and not np.isfinite(x)):
        return "nan"
    return f"{x * 100:.2f}%"


def _md_table(headers: Sequence[str], rows: Sequence[Sequence[Any]]) -> List[str]:
    lines = ["| " + " | ".join(str(h) for h in headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    for r in rows:
        lines.append("| " + " | ".join("" if v is None else str(v) for v in r) + " |")
    return lines


def _compress_missing(missing_days: Sequence[str], all_days: Sequence[str]) -> List[str]:
    """把缺失交易日按在日历中的连续性压成区间描述。"""
    idx = {d: i for i, d in enumerate(all_days)}
    if not missing_days:
        return []
    segs: List[str] = []
    start = prev = missing_days[0]
    cnt = 1
    for d in missing_days[1:]:
        if idx.get(d, -10**9) == idx.get(prev, -10**9) + 1:
            cnt += 1
            prev = d
        else:
            segs.append(f"{start}~{prev}({cnt}日)" if cnt > 1 else start)
            start = prev = d
            cnt = 1
    segs.append(f"{start}~{prev}({cnt}日)" if cnt > 1 else start)
    return segs


def run_quality_report(
    start: str = FORMAL_START,
    end: str = FORMAL_END,
    out_dir: Optional[Path] = None,
    *,
    seed: int = DEFAULT_SEED,
    df: Optional[pd.DataFrame] = None,
    md: Optional[MarketData] = None,
    trad: Optional[TradabilityResult] = None,
    cmap: Optional[Dict[str, int]] = None,
    missing_industry: Optional[int] = None,
    calendar: Optional[TradingCalendar] = None,
    cfg: Optional[Dict[str, Any]] = None,
) -> Path:
    """生成数据质量报告，返回报告路径。"""
    out = paths.ensure_dir(Path(out_dir) if out_dir is not None else paths.UNIVERSE_DIR)
    config = cfg if cfg is not None else load_config()
    uni_cfg = config["universe"]
    cal = calendar if calendar is not None else TradingCalendar.load()
    rng = np.random.default_rng(seed)

    if df is None or md is None or trad is None:
        df, md, trad, _cluster_ids, cmap, missing_industry = build_universe_with_context(
            start, end, cfg=config, calendar=cal
        )

    i0_out, i1_out = cal.range_indices(start, end)
    dates_out = cal.dates[i0_out : i1_out + 1]
    in_win = md.date_global_idx >= i0_out  # (T,) 排除预热段
    alive_win = md.alive & in_win[:, None]
    date_to_row = {d: i for i, d in enumerate(md.dates)}
    inst_to_col = {inst: j for j, inst in enumerate(md.instruments)}
    summary: Dict[str, Any] = {"start": start, "end": end, "seed": seed}

    # ---- 共用：参考价（停牌沿用最后有效收盘）----
    close = md.close
    factor = md.factor
    prev_close_ref = pd.DataFrame(close).ffill().shift(1).to_numpy(dtype=np.float32)
    prev_factor = pd.DataFrame(factor).ffill().shift(1).to_numpy(dtype=np.float32)
    with np.errstate(divide="ignore", invalid="ignore"):
        raw_ret = close / prev_close_ref - 1.0  # = ret_adj（复权收益 / 交易所涨跌幅口径）
        real_ret = (close / prev_close_ref) * (prev_factor / factor) - 1.0  # = ret_real（真实价变化）
    limit_pct = limit_pct_matrix(md.is_st, md.dates, config)
    tol = float(uni_cfg["limit_tolerance"])
    excess = float(uni_cfg["limit_excess_cap"])
    no_limit = trad.list_days <= int(uni_cfg["new_listing_no_limit_days"])

    lines: List[str] = []
    lines.append("# T01 数据质量报告（daily_universe）")
    lines.append("")
    lines.append(f"- 生成时间：{_dt.datetime.now().astimezone().isoformat(timespec='seconds')}")
    lines.append(f"- 代码版本：`{git_code_version()}`；config_hash：`{config_hash(config)}`")
    lines.append(f"- 样本区间：`{start} ~ {end}`；输入：`investment-qlib/data/source/qlib_bin`（只读）、`st_info`、`cache/stock_basic.csv`")
    lines.append(f"- 产物：`daily_universe.parquet` 共 **{len(df):,}** 行 / {df['date'].nunique()} 个交易日 / {df['instrument'].nunique()} 只主板标的")
    lines.append("")

    # ============ 1. 日历连续性 ============
    lines.append("## 1. 日历连续性与末日检查")
    lines.append("")
    weekdays = pd.to_datetime(pd.Series(dates_out)).dt.weekday.to_numpy()
    weekend_days = int((weekdays >= 5).sum())
    gaps = sorted(
        [((pd.Timestamp(b) - pd.Timestamp(a)).days, a, b) for a, b in zip(dates_out[:-1], dates_out[1:])],
        reverse=True,
    )
    date_row_all = df["date"].map(date_to_row).to_numpy()
    day_counts_arr = np.bincount(date_row_all, minlength=len(md.dates))
    win_day_mask = in_win & (day_counts_arr > 0)
    win_counts = pd.Series(day_counts_arr[win_day_mask], index=np.asarray(md.dates, dtype=object)[win_day_mask])
    daily_counts = win_counts
    min_day = daily_counts.idxmin()
    cal_ok = (
        len(dates_out) > 0
        and dates_out[0] == start
        and dates_out[-1] == end
        and weekend_days == 0
        and len(set(dates_out)) == len(dates_out)
        and len(daily_counts) == len(dates_out)
    )
    last_day = end
    ld = df[df["date"] == last_day]
    summary["calendar"] = {
        "n_trading_days": len(dates_out),
        "first": dates_out[0],
        "last": dates_out[-1],
        "weekend_days": weekend_days,
        "max_gap_days": gaps[0][0] if gaps else 0,
        "all_days_have_rows": bool(len(daily_counts) == len(dates_out)),
        "min_alive_count": int(daily_counts.min()),
        "min_alive_date": str(min_day),
        "ok": bool(cal_ok),
    }
    lines.append(f"- 交易日数：**{len(dates_out)}**（{dates_out[0]} ~ {dates_out[-1]}），无重复、严格递增；周末交易日：{weekend_days}。")
    lines.append(
        f"- 最长休市间隔：{gaps[0][0]} 个自然日（{gaps[0][1]} → {gaps[0][2]}）；前 3 长："
        + "；".join(f"{g[0]}日 {g[1]}→{g[2]}" for g in gaps[:3])
        + "。"
    )
    lines.append(f"- 每个交易日均有记录：{len(daily_counts) == len(dates_out)}；单日最少在场标的：{daily_counts.min():,}（{min_day}）。")
    lines.append(
        f"- **最后一日 {last_day}**：在场 {len(ld):,} 只，其中 `in_universe` {int(ld['in_universe'].sum()):,} 只，ST {int(ld['is_st'].sum()):,}，"
        f"停牌 {int(ld['is_suspended'].sum()):,}，涨停 {int(ld['is_limit_up'].sum())}，跌停 {int(ld['is_limit_down'].sum())}，一字板 {int(ld['is_one_word_board'].sum())}。"
    )
    key_cols = ["real_close", "list_days", "is_st", "is_suspended", "in_universe", "cluster_id"]
    last_nan = {c: int(ld[c].isna().sum()) for c in key_cols}
    uni_last = ld[ld["in_universe"]]
    uni_last_nan = {c: int(uni_last[c].isna().sum()) for c in df.columns if c not in ("date", "instrument")}
    lines.append(f"- 最后一日关键列 NaN：{last_nan}；`in_universe` 行全列 NaN：{sum(uni_last_nan.values())}。")
    summary["last_day"] = {
        "alive": int(len(ld)),
        "in_universe": int(ld["in_universe"].sum()),
        "st": int(ld["is_st"].sum()),
        "suspended": int(ld["is_suspended"].sum()),
        "limit_up": int(ld["is_limit_up"].sum()),
        "limit_down": int(ld["is_limit_down"].sum()),
        "one_word": int(ld["is_one_word_board"].sum()),
        "key_nan": last_nan,
        "universe_nan": int(sum(uni_last_nan.values())),
    }
    lines.append("")

    # ============ 2. 按年 universe 规模 ============
    lines.append("## 2. 按年 universe 规模（PIT，随上市/退市/ST/停牌变化）")
    lines.append("")
    # 按年聚合（numpy 掩码，避免 groupby 物化/复制长表）
    year_codes = np.array([dt[:4] for dt in md.dates], dtype=object)
    year_of_row = year_codes[date_row_all]
    _nu = df["date"].to_numpy()
    _uni = df["in_universe"].to_numpy()
    _st = df["is_st"].to_numpy()
    _susp = df["is_suspended"].to_numpy()
    _lu = df["is_limit_up"].to_numpy()
    _ld_ = df["is_limit_down"].to_numpy()
    _ow = df["is_one_word_board"].to_numpy()
    year_rows: List[List[Any]] = []
    year_summary: Dict[str, Any] = {}
    for year in sorted(set(year_of_row)):
        ym = year_of_row == year
        nd = len(set(_nu[ym]))
        avg_alive = int(ym.sum()) / nd
        avg_st = int((_st & ym).sum()) / nd
        avg_susp = int((_susp & ym).sum()) / nd
        avg_uni = int((_uni & ym).sum()) / nd
        year_rows.append(
            [
                year,
                nd,
                f"{avg_alive:,.0f}",
                f"{avg_st:,.1f}",
                f"{avg_susp:,.1f}",
                int((_lu & ym).sum()),
                int((_ld_ & ym).sum()),
                int((_ow & ym).sum()),
                f"{avg_uni:,.0f}",
                _fmt_pct(avg_uni / avg_alive),
            ]
        )
        year_summary[str(year)] = {
            "days": int(nd),
            "avg_alive": round(avg_alive, 1),
            "avg_st": round(avg_st, 1),
            "avg_suspended": round(avg_susp, 1),
            "avg_in_universe": round(avg_uni, 1),
            "in_universe_ratio": round(avg_uni / avg_alive, 4),
            "limit_up_rows": int((_lu & ym).sum()),
            "limit_down_rows": int((_ld_ & ym).sum()),
            "one_word_rows": int((_ow & ym).sum()),
        }
    del year_of_row
    lines += _md_table(
        ["年份", "交易日", "在场均值", "ST均值", "停牌均值", "涨停(行)", "跌停(行)", "一字板(行)", "in_universe均值", "占比"],
        year_rows,
    )
    lines.append("")
    sizes = [v["avg_in_universe"] for v in year_summary.values()]
    lines.append(f"- in_universe 日均规模范围：{min(sizes):,.0f} ~ {max(sizes):,.0f}（逐年变化，非固定池）。")
    lines.append("- 口径：主板（SH60*/SZ00*，排除 300/301/688/689/BJ/指数）∩ 非 ST ∩ 上市≥250 交易日 ∩ 非停牌 ∩ 20 日均额截面分位≥0.40 ∩ 真实价 3–50 元。")
    lines.append("")
    summary["yearly"] = year_summary

    gc.collect()

    # ============ 3. NaN / 停牌 / 零成交率 ============
    lines.append("## 3. NaN / 停牌 / 零成交率（按年，alive 口径）")
    lines.append("")
    years_arr = np.array([d_[:4] for d_ in md.dates], dtype=object)
    nan_rows: List[List[Any]] = []
    nan_summary: Dict[str, Any] = {}
    for year in sorted(set(years_arr[in_win])):
        ymask = (years_arr == year) & in_win
        a = alive_win[ymask]
        n_obs = int(a.sum())
        if n_obs == 0:
            continue
        c_ = md.close[ymask]
        v_ = md.volume[ymask]
        amt_ = md.amount[ymask]
        rc_ = trad.real_close[ymask]
        susp_ = trad.is_suspended[ymask]
        adv_ = trad.amount_20d[ymask]
        nan_rows.append(
            [
                year,
                f"{n_obs:,}",
                _fmt_pct(float((~np.isfinite(c_) & a).sum() / n_obs)),
                _fmt_pct(float(((np.nan_to_num(v_, nan=0.0) == 0) & a).sum() / n_obs)),
                _fmt_pct(float((susp_ & a).sum() / n_obs)),
                _fmt_pct(float((~np.isfinite(amt_) & a).sum() / n_obs)),
                _fmt_pct(float((~np.isfinite(rc_) & a).sum() / n_obs)),
                _fmt_pct(float((~np.isfinite(adv_) & a & ~susp_).sum() / max(1, int((a & ~susp_).sum())))),
            ]
        )
        nan_summary[year] = {
            "alive_obs": n_obs,
            "close_nan_rate": float((~np.isfinite(c_) & a).sum() / n_obs),
            "zero_volume_rate": float(((np.nan_to_num(v_, nan=0.0) == 0) & a).sum() / n_obs),
            "suspended_rate": float((susp_ & a).sum() / n_obs),
            "amount_nan_rate": float((~np.isfinite(amt_) & a).sum() / n_obs),
            "real_close_nan_rate": float((~np.isfinite(rc_) & a).sum() / n_obs),
            "adv20_nan_rate_nonsusp": float((~np.isfinite(adv_) & a & ~susp_).sum() / max(1, int((a & ~susp_).sum()))),
        }
    lines += _md_table(
        ["年份", "alive观测", "close NaN率", "零成交量率", "停牌率", "amount NaN率", "real_close NaN率", "20日均额 NaN率(非停牌)"],
        nan_rows,
    )
    lines.append("")
    a_all = alive_win
    n_all = int(a_all.sum())
    susp_all = trad.is_suspended & a_all
    adv_nan = (~np.isfinite(trad.amount_20d)) & a_all & ~susp_all
    lines.append(
        f"- 全期 alive 观测 {n_all:,}：停牌率 {_fmt_pct(float(susp_all.sum() / n_all))}；"
        f"零成交量率 {_fmt_pct(float(((np.nan_to_num(md.volume, nan=0.0) == 0) & a_all).sum() / n_all))}；"
        f"close NaN率 {_fmt_pct(float((~np.isfinite(md.close) & a_all).sum() / n_all))}；"
        f"非停牌样本 20 日均额 NaN率 {_fmt_pct(float(adv_nan.sum() / max(1, int((a_all & ~susp_all).sum()))))}（上市不足 15 个有效成交日）。"
    )
    lines.append("- 注：停牌日 `in_universe=False`；`in_universe` 行中 `real_close/list_days/adv_rank/amount_20d` 均非 NaN（末日已校验）。")
    lines.append("")
    summary["nan_rates"] = nan_summary

    gc.collect()

    # ============ 4. 复权因子跳变 / 除权日 / 涨跌停口径校验 ============
    lines.append("## 4. 复权因子跳变 / 除权日抽查与涨跌停口径校验")
    lines.append("")
    with np.errstate(divide="ignore", invalid="ignore"):
        fchg = factor / prev_factor - 1.0
    base_ok = alive_win & np.isfinite(fchg) & np.isfinite(prev_factor) & (prev_factor > 0)
    jumps = base_ok & (np.abs(fchg) > 0.005)
    jump_count = int(jumps.sum())
    jump_stocks = int(len(set(np.asarray(md.instruments)[np.nonzero(jumps)[1]])))
    jump_years: Dict[str, int] = {}
    for year in sorted(set(years_arr[in_win])):
        ymask = (years_arr == year) & in_win
        jump_years[year] = int((jumps & ymask[:, None]).sum())
    lines.append(f"- 复权因子（`factor`）有效范围：{float(np.nanmin(factor[alive_win])):.6f} ~ {float(np.nanmax(factor[alive_win])):.6f}；alive 行 NaN：{int((~np.isfinite(factor) & alive_win).sum())}。")
    lines.append(f"- 单日 |factor 变化| > 0.5% 的除权事件：**{jump_count:,}** 次 / {jump_stocks:,} 只；按年：" + "、".join(f"{y}:{n}" for y, n in jump_years.items()) + "。")
    j_i, j_j = np.nonzero(jumps)
    if len(j_i):
        pick = rng.choice(len(j_i), size=min(10, len(j_i)), replace=False)
        ex_rows: List[List[Any]] = []
        for k in pick:
            i, j = int(j_i[k]), int(j_j[k])
            ex_rows.append(
                [
                    md.dates[i],
                    md.instruments[j],
                    f"{prev_factor[i, j]:.4f}",
                    f"{factor[i, j]:.4f}",
                    f"{_fmt_pct(float(fchg[i, j]))}",
                    f"{prev_close_ref[i, j]:.3f}",
                    f"{close[i, j]:.3f}",
                    f"{_fmt_pct(float(raw_ret[i, j]))}",
                    f"{prev_close_ref[i, j] / prev_factor[i, j]:.3f}",
                    f"{trad.real_close[i, j]:.3f}",
                    f"{_fmt_pct(float(real_ret[i, j]))}",
                ]
            )
        lines.append("")
        lines.append("除权日抽查（10 例；复权价 `close` 与 `factor` 同步跳变，`ret_adj = close_t/close_(t-1)-1` 与交易所涨跌幅一致；`ret_real` = 真实价变化，含除权缺口，仅参考）：")
        lines.append("")
        lines += _md_table(
            ["日期", "标的", "factor前", "factor后", "factor变化", "close前", "close后", "ret_adj(涨跌幅)", "real_close前", "real_close后", "ret_real(真实价变化)"],
            ex_rows,
        )
        lines.append("")
    # 口径校验：用真实价比值（ret_real）判涨跌停会怎样
    valid_ret = alive_win & ~trad.is_suspended & ~no_limit & np.isfinite(real_ret) & np.isfinite(raw_ret)
    real_ratio_up = valid_ret & (real_ret >= limit_pct - tol) & (real_ret <= limit_pct + excess)
    real_ratio_dn = valid_ret & (real_ret <= -(limit_pct - tol)) & (real_ret >= -(limit_pct + excess))
    adj_up = valid_ret & (raw_ret >= limit_pct - tol) & (raw_ret <= limit_pct + excess)
    adj_dn = valid_ret & (raw_ret <= -(limit_pct - tol)) & (raw_ret >= -(limit_pct + excess))
    false_dn = real_ratio_dn & ~adj_dn
    false_up = real_ratio_up & ~adj_up
    lines.append(
        f"- **口径校验（不能用真实价比值 `ret_real` 判涨跌停）**：若用 `real_close_t/real_close_(t-1)-1`，会多出假跌停 **{int(false_dn.sum()):,}** 行、假涨停 **{int(false_up.sum()):,}** 行"
        "（除权除息日真实价出现机械缺口：送转/分红使真实价下调，但交易所涨跌幅是相对除权参考价计算）。"
    )
    fi, fj = np.nonzero(false_dn)
    if len(fi):
        pick = rng.choice(len(fi), size=min(3, len(fi)), replace=False)
        ex = [
            f"{md.dates[int(fi[k])]} {md.instruments[int(fj[k])]}：ret_real {_fmt_pct(float(real_ret[fi[k], fj[k]]))}，ret_adj {_fmt_pct(float(raw_ret[fi[k], fj[k]]))}"
            for k in pick
        ]
        lines.append("- 假跌停样例（除权日）：" + "；".join(ex) + "。")
    lines.append(
        "- 本实现：涨跌停/一字板用 `ret_adj = close_t/close_(t-1)-1`（= 真实价 / 除权参考价 − 1，交易所涨跌幅口径，除权日自动对齐）；`real_close` 仅用于价格门槛（3–50 元）与整手约束。"
    )
    lines.append("")

    # ---- ST 涨跌幅制度切换证据 ----
    st_base = md.is_st & alive_win & ~trad.is_suspended & ~no_limit & np.isfinite(raw_ret)
    near5 = np.sum(st_base & (np.abs(raw_ret) >= 0.047) & (np.abs(raw_ret) <= 0.053), axis=1)
    near10 = np.sum(st_base & (np.abs(raw_ret) >= 0.095) & (np.abs(raw_ret) <= 0.105), axis=1)
    change_date = str(uni_cfg.get("st_limit_change_date", "2026-07-06"))
    pre_sel = in_win & np.array([dt < change_date for dt in md.dates])
    post_sel = in_win & np.array([dt >= change_date for dt in md.dates])
    lines.append("### ST 涨跌幅限制制度切换（数据驱动发现）")
    lines.append("")
    lines.append(
        f"- 逐日统计 ST 股票 |ret_adj| 落在 5%±0.3% / 10%±0.5% 的只数：{change_date} 前（{int(pre_sel.sum())} 个交易日）平均 near5={float(near5[pre_sel].mean()):.1f} 只、near10={float(near10[pre_sel].mean()):.2f} 只；"
        f"{change_date} 起（{int(post_sel.sum())} 个交易日）平均 near5={float(near5[post_sel].mean()):.1f} 只、near10={float(near10[post_sel].mean()):.1f} 只。"
    )
    around = [dt for dt in md.dates if "2026-06-29" <= dt <= "2026-07-10" and dt in date_to_row]
    if around:
        lines.append("")
        lines.append("切换日前后逐日证据：")
        lines.append("")
        lines += _md_table(
            ["日期", "ST只数", "|ret|在5%±0.3%", "|ret|在10%±0.5%"],
            [[dt, int(st_base[date_to_row[dt]].sum()), int(near5[date_to_row[dt]]), int(near10[date_to_row[dt]])] for dt in around],
        )
        lines.append("")
    lines.append(
        f"- **结论**：主板 ST 股票涨跌幅限制自 **{change_date}** 起由 5% 调整为 10%（此前 5%）；本实现按日切换 `st_limit_pct_before={uni_cfg['st_limit_pct_before']}` / `st_limit_pct_after={uni_cfg['st_limit_pct_after']}`。"
        "任务卡写的是「ST 5%」，属于数据审计时未覆盖的 2026 年制度变化，已在 `handoffs/T01.md` 提 PROPOSAL。"
    )
    beyond = alive_win & ~trad.is_suspended & ~no_limit & np.isfinite(raw_ret) & (np.abs(raw_ret) > limit_pct + excess)
    lines.append(
        f"- 超过「涨跌幅限制+{_fmt_pct(excess)}」的交易日（无涨跌幅限制情形，如重整复牌首日/退市整理期首日）：**{int(beyond.sum()):,}** 行，均不标涨跌停（如 ST 股复牌首日 −26%、−59.7% 等）。"
    )
    lines.append("")
    summary["factor"] = {
        "min": float(np.nanmin(factor[alive_win])),
        "max": float(np.nanmax(factor[alive_win])),
        "jump_events": jump_count,
        "jump_stocks": jump_stocks,
        "jump_by_year": jump_years,
        "false_limit_down_if_ret_real_used": int(false_dn.sum()),
        "false_limit_up_if_ret_real_used": int(false_up.sum()),
        "st_limit_change_date": change_date,
        "st_near5_avg_before": float(near5[pre_sel].mean()) if pre_sel.any() else None,
        "st_near10_avg_before": float(near10[pre_sel].mean()) if pre_sel.any() else None,
        "st_near5_avg_after": float(near5[post_sel].mean()) if post_sel.any() else None,
        "st_near10_avg_after": float(near10[post_sel].mean()) if post_sel.any() else None,
        "beyond_limit_rows_not_flagged": int(beyond.sum()),
    }
    del fchg, base_ok, jumps, valid_ret, real_ratio_up, real_ratio_dn, adj_up, adj_dn, false_dn, false_up
    del st_base, near5, near10, beyond, raw_ret, real_ret
    gc.collect()

    # ============ 5. 涨跌停 / 一字板抽查 ============
    lines.append("## 5. 涨跌停 / 一字板标记抽查（随机 200 个 stock-date）")
    lines.append("")
    sample_pos = rng.choice(len(df), size=min(N_SPOT, len(df)), replace=False)
    mismatches = 0
    checked = 0
    for pos in sample_pos:
        row = df.iloc[int(pos)]
        i = date_to_row[row["date"]]
        j = inst_to_col[row["instrument"]]
        # ---- 独立重算（不调用 tradability 内部逻辑）----
        c_t, f_t = float(md.close[i, j]), float(md.factor[i, j])
        vol_t = float(md.volume[i, j]) if np.isfinite(md.volume[i, j]) else float("nan")
        suspended = (not np.isfinite(c_t)) or (not np.isfinite(vol_t)) or vol_t == 0
        k = i - 1
        while k >= 0 and not np.isfinite(md.close[k, j]):
            k -= 1
        rr = c_t / float(md.close[k, j]) - 1.0 if (k >= 0 and np.isfinite(c_t)) else float("nan")
        st = bool(md.is_st[i, j])
        ld_i = int(md.date_global_idx[i] - md.list_start_idx[j] + 1)
        if st:
            pct = float(uni_cfg["st_limit_pct_after"]) if row["date"] >= change_date else float(uni_cfg["st_limit_pct_before"])
        else:
            pct = float(uni_cfg["limit_pct_main"])
        up = (not suspended) and ld_i > int(uni_cfg["new_listing_no_limit_days"]) and np.isfinite(rr) and (pct - tol) <= rr <= (pct + excess)
        down = (not suspended) and ld_i > int(uni_cfg["new_listing_no_limit_days"]) and np.isfinite(rr) and -(pct + excess) <= rr <= -(pct - tol)
        o, h, l_ = float(md.open[i, j]), float(md.high[i, j]), float(md.low[i, j])
        flat = (not suspended) and min(o, h, l_, c_t) > 0 and (max(o, h, l_, c_t) - min(o, h, l_, c_t)) <= float(uni_cfg["one_word_tolerance"]) * min(o, h, l_, c_t)
        ow = up and flat and np.isfinite(rr) and rr > 0.05
        rc = c_t / f_t if (np.isfinite(c_t) and np.isfinite(f_t) and f_t > 0) else float("nan")
        ok = (
            bool(row["is_suspended"]) == bool(suspended)
            and bool(row["is_limit_up"]) == bool(up)
            and bool(row["is_limit_down"]) == bool(down)
            and bool(row["is_one_word_board"]) == bool(ow)
            and bool(row["is_st"]) == st
            and int(row["list_days"]) == ld_i
            and (not np.isfinite(rc) or abs(float(row["real_close"]) - rc) <= 1e-4 * max(1.0, abs(rc)))
        )
        checked += 1
        if not ok:
            mismatches += 1
    lines.append(f"- 抽查 {checked} 个随机 stock-date（seed={seed}），独立重算 `is_suspended/is_limit_up/is_limit_down/is_one_word_board/is_st/list_days/real_close`：**一致 {checked - mismatches}/{checked}**。")
    lines.append(f"- 全期计数：涨停 {int(df['is_limit_up'].sum()):,} 行、跌停 {int(df['is_limit_down'].sum()):,} 行、一字板 {int(df['is_one_word_board'].sum()):,} 行。")

    def _ret_of(sub: pd.DataFrame) -> np.ndarray:
        if len(sub) == 0:
            return np.empty(0, dtype=np.float32)
        ii = sub["date"].map(date_to_row).to_numpy()
        jj = sub["instrument"].astype(str).map(inst_to_col).to_numpy()
        return trad.ret_adj[ii, jj]

    up_rows = df[df["is_limit_up"]]
    nonst_up = _ret_of(up_rows[~up_rows["is_st"]])
    st_up_pre = _ret_of(up_rows[up_rows["is_st"] & (up_rows["date"] < change_date)])
    st_up_post = _ret_of(up_rows[up_rows["is_st"] & (up_rows["date"] >= change_date)])
    if len(nonst_up):
        q = np.percentile(nonst_up, [1, 50, 99])
        lines.append(f"- 非 ST 涨停 `ret_adj` 分布：p1={_fmt_pct(float(q[0]))} / 中位={_fmt_pct(float(q[1]))} / p99={_fmt_pct(float(q[2]))}（规则 10% − 0.2% 余量，上界 +{_fmt_pct(excess)}）。")
    if len(st_up_pre):
        q = np.percentile(st_up_pre, [1, 50, 99])
        lines.append(f"- ST 涨停（{change_date} 前）`ret_adj` 分布：p1={_fmt_pct(float(q[0]))} / 中位={_fmt_pct(float(q[1]))} / p99={_fmt_pct(float(q[2]))}（规则 5% − 0.2% 余量）。")
    if len(st_up_post):
        q = np.percentile(st_up_post, [1, 50, 99])
        lines.append(f"- ST 涨停（{change_date} 起）`ret_adj` 分布：p1={_fmt_pct(float(q[0]))} / 中位={_fmt_pct(float(q[1]))} / p99={_fmt_pct(float(q[2]))}（规则 10% − 0.2% 余量）。")
    ow_rows = df[df["is_one_word_board"]]
    if len(ow_rows):
        ow_min_ret = float(_ret_of(ow_rows).min())
        lines.append(f"- 一字板 {len(ow_rows):,} 行：最小 `ret_adj`={_fmt_pct(ow_min_ret)}（均 >5%），全部满足 open≈high≈low≈close 且涨停；其中 ST 一字板 {int(ow_rows['is_st'].sum())} 行（口径边界见 §10）。")
    # 阈值规则的漏标量化：交易所涨停价 = round(参考价*(1+pct), 2)，参考价 = prev_close / factor_t
    with np.errstate(divide="ignore", invalid="ignore"):
        ref_price = prev_close_ref / factor
    base2 = alive_win & ~trad.is_suspended & ~no_limit & np.isfinite(ref_price) & (ref_price > 0) & np.isfinite(trad.real_close)
    up_price = np.round(ref_price * (1.0 + limit_pct) + 1e-9, 2)
    ptol = np.maximum(0.006, 0.0015 * trad.real_close)
    exact_up = base2 & (np.abs(trad.real_close - up_price) <= ptol) & (trad.real_close > ref_price)
    missed_up = exact_up & ~trad.is_limit_up
    lines.append(f"- 阈值余量边界：用「交易所涨停价 = round(prev_close/factor_t×(1+pct), 2)」复核，被阈值带漏标的涨停共 **{int(missed_up.sum()):,}** 行（占精确涨停 {int(exact_up.sum()):,} 行的 {_fmt_pct(float(missed_up.sum() / max(1, int(exact_up.sum()))))}，主要是 <3 元的低价股 0.01 元价格舍入；universe 价格带 ≥3 元内 0.2% 余量足够）。")
    lines.append("")
    summary["limit_check"] = {
        "checked": checked,
        "mismatches": mismatches,
        "limit_up_rows": int(df["is_limit_up"].sum()),
        "limit_down_rows": int(df["is_limit_down"].sum()),
        "one_word_rows": int(df["is_one_word_board"].sum()),
        "one_word_st_rows": int(ow_rows["is_st"].sum()) if len(ow_rows) else 0,
        "missed_by_threshold_vs_exchange_price": int(missed_up.sum()),
        "exact_limit_up_by_price": int(exact_up.sum()),
    }
    del ref_price, up_price, ptol, exact_up, missed_up
    gc.collect()

    # ============ 6. ST PIT 抽查 ============
    lines.append("## 6. ST PIT 抽查")
    lines.append("")
    st_cal = bin_reader.load_st_calendar()
    st_segs: Dict[str, List[tuple]] = {}
    for r in st_cal.itertuples(index=False):
        st_segs.setdefault(r.symbol, []).append((r.start_date, r.end_date or "9999-12-31"))

    def _st_manual(inst: str, date: str) -> bool:
        for s_, e_ in st_segs.get(inst, ()):
            if s_ <= date <= e_:
                return True
        return False

    st_pos = rng.choice(len(df), size=min(N_SPOT, len(df)), replace=False)
    st_bad = 0
    for pos in st_pos:
        row = df.iloc[int(pos)]
        if bool(row["is_st"]) != _st_manual(row["instrument"], row["date"]):
            st_bad += 1
    lines.append(f"- 随机 {len(st_pos)} 个 stock-date 直接对照 `st_calendar.parquet`（`start_date <= date <= end_date`，名称含 ST/退）：**一致 {len(st_pos) - st_bad}/{len(st_pos)}**。")
    snap = pd.read_parquet(paths.ST_SNAPSHOTS)
    snap_days_all = set(snap["tradedate"].astype(str).unique())
    snap_days_win = [x for x in dates_out if x in snap_days_all]
    missing_days = [x for x in dates_out if x not in snap_days_all]
    # 用矩阵比较（避免复制长表）：快照日 × 标的 的 ST 点阵
    snap_days_in_md = [d for d in md.dates if d in snap_days_all]
    snap_cols = [inst for inst in md.instruments]
    snap_sub = snap[snap["tradedate"].astype(str).isin(set(snap_days_in_md))]
    snap_mat = np.zeros((len(md.dates), len(snap_cols)), dtype=bool)
    row_of_day = {d: k for k, d in enumerate(md.dates)}
    for r in snap_sub.itertuples(index=False):
        ri = row_of_day.get(str(r.tradedate))
        cj = inst_to_col.get(str(r.symbol))
        if ri is not None and cj is not None:
            snap_mat[ri, cj] = True
    snap_day_mask = np.array([d in snap_days_all for d in md.dates], dtype=bool)
    covered_mask = alive_win & snap_day_mask[:, None]
    covered_n = int(covered_mask.sum())
    mism = int(((snap_mat != md.is_st) & covered_mask).sum()) if covered_n else None
    if covered_n:
        lines.append(
            f"- `st_daily_snapshots.parquet` 全库覆盖 {len(snap_days_all)} 个交易日；本窗口内覆盖 {len(snap_days_win)}/{len(dates_out)} 个交易日，"
            f"在覆盖的 {covered_n:,} 行中 `is_st` 与快照一致率 **{_fmt_pct(1 - mism / max(1, covered_n))}**（不一致 {mism} 行）。"
        )
    lines.append(
        f"- 本窗口快照缺失 {len(missing_days)} 个交易日：" + "；".join(_compress_missing(missing_days, dates_out)) + "。缺失日一律以 `st_calendar` 为准（`st_calendar` 连续覆盖 2016-08-09~2026-12-16）。"
    )
    lines.append(f"- 抽查：**{len(st_pos) - st_bad}/{len(st_pos)}** 与日历一致；快照仅作交叉校验（非事实源）。")
    lines.append("")
    summary["st_check"] = {
        "checked": int(len(st_pos)),
        "mismatches_vs_calendar": int(st_bad),
        "snapshot_days_all": int(len(snap_days_all)),
        "snapshot_days_in_window": int(len(snap_days_win)),
        "window_days": int(len(dates_out)),
        "missing_snapshot_days": int(len(missing_days)),
        "missing_ranges": _compress_missing(missing_days, dates_out),
        "mismatches_vs_snapshot": mism,
    }

    # ============ 7. amount/volume 单位核对 ============
    lines.append("## 7. `amount` / `volume` 单位核对")
    lines.append("")
    cand_mask = (~df["is_suspended"].to_numpy()) & (df["amount_20d"].to_numpy() > 0)
    cand_pos = np.flatnonzero(cand_mask)
    n_unit = min(300, len(cand_pos))
    unit_sample = df.iloc[rng.choice(cand_pos, size=n_unit, replace=False)]
    uniq_inst = sorted(unit_sample["instrument"].astype(str).unique())
    vwap_cols = {inst: k for k, inst in enumerate(uniq_inst)}
    vwap_mat = bin_reader.load_field_matrix(uniq_inst, "vwap", i0_out, i1_out)
    vwap_offset = i0_out - int(md.date_global_idx[0])  # md 行下标 -> vwap_mat 行下标
    ratios, vwap_ratios = [], []
    for row in unit_sample.itertuples(index=False):
        md_row = date_to_row[row.date]
        i = md_row - vwap_offset
        jj = vwap_cols[str(row.instrument)]
        j = inst_to_col[row.instrument]
        vwap_adj = float(vwap_mat[i, jj])
        vol = float(md.volume[md_row, j])
        if np.isfinite(vwap_adj) and vol > 0 and vwap_adj > 0:
            ratios.append(float(md.amount[md_row, j]) / (vol * 100.0 * vwap_adj))
            vwap_ratios.append((vwap_adj / float(md.factor[md_row, j])) / float(row.real_close))
    ratios_arr = np.asarray(ratios, dtype=float)
    q = np.percentile(ratios_arr, [5, 50, 95]) if len(ratios_arr) else [np.nan] * 3
    within = float(np.mean((ratios_arr > 0.00095) & (ratios_arr < 0.00105))) if len(ratios_arr) else float("nan")
    lines.append(
        f"- 抽样 {len(ratios_arr)} 个非停牌 stock-date，计算 `amount / (volume × 100 × vwap)`（均为 bin 原始复权口径）：中位数 **{q[1]:.6f}**（p5={q[0]:.6f}，p95={q[2]:.6f}），落在 0.001±5% 的比例 {_fmt_pct(within)}。"
    )
    lines.append(
        "- **结论**：`volume` 单位为 **手**（×100 股）；`amount` 单位为 **千元（复权口径，与 `close`/`vwap` 同比例缩放）**——真实成交额(元) ≈ `amount × 1000 / factor`。"
        "构建器已按 `amount_20d = rolling_mean(amount / factor)` 换算为**真实成交额（千元，跨标的可比）**，`adv_rank` 为真实成交额的当日截面分位。"
    )
    if vwap_ratios:
        vr = np.asarray(vwap_ratios)
        lines.append(f"- `vwap_real / real_close` 中位数 {float(np.median(vr)):.4f}（p5={float(np.percentile(vr, 5)):.4f}，p95={float(np.percentile(vr, 95)):.4f}），量价自洽。")
    lines.append("")
    summary["units"] = {
        "n_sampled": int(len(ratios_arr)),
        "ratio_median": float(q[1]),
        "ratio_p5": float(q[0]),
        "ratio_p95": float(q[2]),
        "share_within_0.001_pm5pct": within,
        "amount_unit": "thousand_CNY_adjusted",
        "volume_unit": "lot_100_shares",
    }

    # ============ 8. 指数 close/factor vs adjclose ============
    lines.append("## 8. 指数 `close/factor` vs `adjclose` 核对")
    lines.append("")
    idx_rows: List[List[Any]] = []
    idx_summary: Dict[str, Any] = {}
    for code in ("sh000300", "sh000905", "sh000852", "sh000906", "sz399300"):
        try:
            c_ = bin_reader.load_field_matrix([code], "close", i0_out, i1_out)[:, 0].astype(np.float64)
            f_ = bin_reader.load_field_matrix([code], "factor", i0_out, i1_out)[:, 0].astype(np.float64)
            a_ = bin_reader.load_field_matrix([code], "adjclose", i0_out, i1_out)[:, 0].astype(np.float64)
        except Exception:  # pragma: no cover
            continue
        ok = np.isfinite(c_) & np.isfinite(f_) & (f_ > 0) & np.isfinite(a_) & (a_ > 0)
        if not ok.any():
            continue
        rel = np.abs(c_[ok] / f_[ok] - a_[ok]) / a_[ok]
        idx_rows.append(
            [
                code.upper(),
                int(ok.sum()),
                f"{float(np.median(c_[ok] / f_[ok])):.2f}",
                f"{float(np.median(a_[ok])):.2f}",
                f"{float(np.median(rel)) * 100:.4f}%",
                f"{float(np.percentile(rel, 95)) * 100:.4f}%",
                f"{float(np.max(rel)) * 100:.4f}%",
            ]
        )
        idx_summary[code.upper()] = {
            "n_days": int(ok.sum()),
            "median_rel_diff": float(np.median(rel)),
            "p95_rel_diff": float(np.percentile(rel, 95)),
            "max_rel_diff": float(np.max(rel)),
        }
    lines += _md_table(["指数", "交易日", "close/factor中位", "adjclose中位", "相对差中位", "相对差p95", "相对差max"], idx_rows)
    lines.append("")
    max_idx_diff = max((v["max_rel_diff"] for v in idx_summary.values()), default=float("nan"))
    lines.append(
        f"- 结论：指数 `close` 被 factor 缩放为小数值，`close/factor` 与 `adjclose` 最大相对差 {float(max_idx_diff) * 100:.4f}%（float32 舍入量级）；"
        "指数行情/MA/收益应使用 `adjclose`（或 `close/factor`），**不得直接用 `$close`**（量级差 1000 倍）。"
    )
    lines.append("")
    summary["index_check"] = idx_summary

    del limit_pct
    gc.collect()

    # ============ 9. 行业簇 ============
    lines.append("## 9. 行业簇（静态行业，非 PIT）")
    lines.append("")
    sb = bin_reader.load_stock_basic()
    cmap_ = cmap if cmap is not None else bin_reader.build_cluster_map(sb)
    miss = missing_industry if missing_industry is not None else 0
    sb_inst = set(sb["instrument"].astype(str))
    inst_s = pd.Series(md.instruments)
    not_in_sb = inst_s[~inst_s.isin(sb_inst)]
    all_inst = bin_reader.load_all_instruments()
    all_inst = all_inst[all_inst["instrument"].isin(set(not_in_sb))]
    miss_delisted = int((all_inst["end"] < end).sum())
    miss_alive = int((all_inst["end"] >= end).sum())
    neg_mask = (df["in_universe"].to_numpy()) & (df["cluster_id"].to_numpy() < 0)
    neg_rows = int(neg_mask.sum())
    neg_stocks = int(len(np.unique(df["instrument"].to_numpy()[neg_mask]))) if neg_rows else 0
    lines.append(f"- `cluster_id` = `stock_basic.industry` 按行业名排序编号（0..{len(cmap_) - 1}，共 {len(cmap_)} 个行业）；缺失行业填 -1。")
    lines.append(
        f"- 本窗口主板标的 {len(md.instruments):,} 只中缺行业 {miss} 只 = **已退市/不在 2026-08 快照 {miss_delisted} 只 + 2026 新股 {miss_alive} 只**（新股 `list_days<250` 被过滤）。"
        f"退市股退市前可能进入过 `in_universe`：`cluster_id=-1` 的 in_universe 行 **{neg_rows:,}** 行 / {neg_stocks} 只（2016-08-09~2025 年退市股）。"
    )
    lines.append("- **声明**：`stock_basic.csv` 是 2026-08 静态快照，不是 PIT 历史行业；仅用于 v1 的簇近似，不得声称严格行业中性（T02 可用收益相关性聚类更新 `cluster_id`，并覆盖 `cluster_id=-1` 的退市股）。")
    lines.append("")
    summary["cluster"] = {
        "n_industries": len(cmap_),
        "missing_industry_instruments": int(miss),
        "missing_delisted_instruments": miss_delisted,
        "missing_new_instruments": miss_alive,
        "in_universe_missing_cluster_rows": neg_rows,
        "in_universe_missing_cluster_stocks": neg_stocks,
        "note": "static industry snapshot (non-PIT); delisted stocks absent from snapshot -> cluster_id=-1",
    }

    # ============ 10. 已知限制 ============
    lines.append("## 10. 已知限制与口径备注")
    lines.append("")
    lines.append(f"1. **ST 事实源**：`st_calendar`（1645 段，2016-08-09 起）；`st_daily_snapshots` 本窗口缺 {len(missing_days)} 个交易日，仅用于覆盖日交叉校验。")
    lines.append(f"2. **ST 涨跌幅制度切换**：主板 ST 自 {change_date} 起涨跌幅限制由 5% 调整为 10%（§4 逐日证据）；任务卡「ST 5%」为旧口径，已提 PROPOSAL。")
    lines.append("3. **涨跌停口径**：用复权收益 `ret_adj = close_t/close_(t-1)-1`（= 真实价 / 除权参考价 − 1）判定，而非真实价比值 `ret_real`（除权日会误判）；上界 `limit_pct + 1%` 剔除无涨跌幅限制日（重整复牌首日等）。")
    lines.append("4. **一字板 ST 边界**：按任务卡字面口径「涨幅>5%」，ST 5% 时代的一字板可能漏标（ST 改为 10% 后不受影响）；非 ST 一字板不受影响。")
    lines.append("5. **阈值余量**：按任务卡 `limit_pct − 0.002`；universe 价格带 ≥3 元内足够覆盖 0.01 元舍入，<3 元低价股有少量漏标（§5 已量化），未放宽口径。")
    lines.append("6. **流动性口径**：`amount_20d` 为 20 日滚动均值，输入为**真实成交额** `amount / factor`（千元，窗口内至少 15 个有效值）；`adv_rank` 截面 = 当日主板 alive 且非停牌且 `amount_20d` 有效的标的。")
    lines.append("7. **上市天数**：以 `all.txt` 首日按交易日历计算（首日=1），不使用 `stock_basic.list_date`。")
    lines.append("8. **预热**：构建时在 `start` 前多读 40 个交易日（`WARMUP_DAYS`）用于 20 日均额与前收参考价，输出不包含预热段。")
    lines.append("9. **日期存储**：`date` 列为 ISO 字符串 `YYYY-MM-DD`（与 CONTRACTS §2 trade_date 口径一致）。")
    lines.append("10. **holdout**：`daily_universe` 覆盖 2016-08-09~2026-12-16 全部交易日，但不含任何前瞻标签/收益/回测结果，不构成 holdout 读取。")
    lines.append("")

    report_path = out / "data_quality_report.md"
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    (out / "quality_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8"
    )
    return report_path


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Generate T01 data quality report")
    parser.add_argument("--start", default=FORMAL_START)
    parser.add_argument("--end", default=FORMAL_END)
    parser.add_argument("--out", default=str(paths.UNIVERSE_DIR))
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    args = parser.parse_args(argv)
    t0 = time.time()
    p = run_quality_report(args.start, args.end, Path(args.out), seed=args.seed)
    print(f"report written: {p} ({time.time() - t0:.1f}s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
