"""生成基础股票池 `my_base_pool.txt`（主板 ∩ 非ST ∩ 未退市，可选行业过滤）。

基础池只做"静态资格"过滤，**不含**任何动态量价条件（那是 select_trend.filter_by_trend 每周做的事）。
`trend_strategy.predict_day` / `roll_train` 以它作为候选全集；文件缺失时会退回全市场扫描，既慢
又让实盘口径与回测不一致，所以这个脚本应当按周/月跑一次。

ST 判定口径（2026-12-15 起）:
    走 `select/st_calendar.py` 的**点阵日历**——按 `as_of` 当天生效的风险警示名单过滤，
    不再读冻结的 `st_info/*.csv` 快照 + 旧 `stock_basic` 名称。
    日历来源: 历史逐日快照(2016-08-09~2026-08-26) + tushare namechange 增量；
    更新脚本 `python -m qlib_project.scripts.update_st_calendar`。

用法:
  python -m qlib_project.select.build_base_pool                 # 主板 + 非ST，写文件
  python -m qlib_project.select.build_base_pool --industry tech # 再叠加科技行业过滤
  python -m qlib_project.select.build_base_pool --dry-run       # 只统计不写文件
  python -m qlib_project.select.build_base_pool --as-of 2025-06-30  # 用当时生效的 ST 日历（回测复现）
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

from qlib_project.constants import BASE_POOL, DATA_PATH, TECH_KEYWORDS
from qlib_project.select.select_trend import _MAINBOARD_RE
from qlib_project.select.st_calendar import calendar_last_coverage, load_calendar, st_codes_on
from qlib_project.utils.util import is_industry, tushare_to_qlib

ALL_INSTRUMENTS = DATA_PATH / "instruments" / "all.txt"
STOCK_BASIC = DATA_PATH.parents[1] / "cache" / "stock_basic.csv"   # data/cache/stock_basic.csv


def load_universe(path: Path = ALL_INSTRUMENTS) -> dict[str, tuple[str, str]]:
    """qlib instruments 文件: 代码 / 起始日 / 结束日，返回 {代码: (起始日, 最后有数据的日期)}。"""
    universe: dict[str, tuple[str, str]] = {}
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            parts = line.split()
            if parts:
                start = parts[1] if len(parts) >= 2 else ""
                end = parts[2] if len(parts) >= 3 else ""
                universe[parts[0].strip().upper()] = (start, end)
    return universe


def load_basic(path: Path = STOCK_BASIC) -> pd.DataFrame:
    """stock_basic 缓存 (ts_code / name / market / industry / delist_date)。"""
    if not path.exists():
        print(f"⚠️ 缺少 {path}, 将只按代码规则判断主板")
        return pd.DataFrame(columns=["qlib_code", "name", "market", "industry", "delist_date"])
    df = pd.read_csv(path, dtype=str, encoding="utf-8-sig", keep_default_na=False)
    df["qlib_code"] = df["ts_code"].map(tushare_to_qlib)
    for col in ("name", "market", "industry", "delist_date"):
        if col not in df.columns:
            df[col] = ""
    return df[["qlib_code", "name", "market", "industry", "delist_date"]]


def build(as_of: str | None = None, industry: str = "all",
          active_within_days: int = 30) -> tuple[list[str], dict]:
    universe = load_universe()
    basic = load_basic()
    basic_map = basic.set_index("qlib_code").to_dict("index") if not basic.empty else {}

    # 长期无行情的标的 (退市/停牌多年) 不进入基础池: end 日期早于锚点 - N 天即视为失效
    anchor = as_of or max((end for _, end in universe.values() if end), default="")
    cutoff = ""
    if anchor:
        cutoff = (pd.Timestamp(anchor) - pd.Timedelta(days=active_within_days)).strftime("%Y-%m-%d")

    # 点阵 ST 名单: as_of 当天生效的风险警示(ST/*ST) + 退市整理(含"退")
    cal = load_calendar()
    if anchor:
        cov = calendar_last_coverage(cal)
        stale = pd.Timestamp(anchor) - pd.Timedelta(days=7)
        if cov is not None and cov < stale.strftime("%Y-%m-%d"):
            raise RuntimeError(
                f"ST 日历只覆盖到 {cov}，落后锚点 {anchor} 超过 7 天；请先跑 "
                f"`python -m qlib_project.scripts.update_st_calendar`"
            )
    st_codes = st_codes_on(anchor, cal=cal) if anchor else set()

    kept, dropped = [], {"未上市": 0, "长期无行情": 0, "非主板": 0, "ST/退市": 0, "已退市": 0, "非目标行业": 0}
    for code, (first_day, last_day) in universe.items():
        if as_of and first_day and first_day > anchor:
            dropped["未上市"] += 1          # 点阵：as_of 时不存在的未来标的不能进池
            continue
        if cutoff and last_day and last_day < cutoff:
            dropped["长期无行情"] += 1
            continue
        if not _MAINBOARD_RE.match(code):
            dropped["非主板"] += 1
            continue
        if code in st_codes:
            dropped["ST/退市"] += 1
            continue
        info = basic_map.get(code)
        if info is None:
            # 基础信息缺失 (多为已退市老票) 时不再做名称判断, 只靠点阵日历与行情有效期
            kept.append(code)
            continue
        if str(info.get("delist_date") or "").strip():
            dropped["已退市"] += 1
            continue
        if industry == "tech" and not is_industry(str(info.get("industry") or ""), tuple(TECH_KEYWORDS)):
            dropped["非目标行业"] += 1
            continue
        kept.append(code)

    stats = {
        "universe": len(universe),
        "kept": len(set(kept)),
        "dropped": dropped,
        "anchor": anchor or "-",
        "cutoff": cutoff or "-",
        "industry": industry,
        "st_codes": len(st_codes),
    }
    return sorted(set(kept)), stats


def main() -> int:
    parser = argparse.ArgumentParser(description="生成基础股票池 my_base_pool.txt")
    parser.add_argument("--as-of", default=None, help="基准日 YYYY-MM-DD（默认=数据最新交易日；ST 日历按此日查）")
    parser.add_argument("--industry", choices=["all", "tech"], default="all",
                        help="all=纯主板; tech=叠加 TECH_KEYWORDS 行业过滤")
    parser.add_argument("--out", default=str(BASE_POOL), help="输出路径")
    parser.add_argument("--active-within-days", type=int, default=30,
                        help="最后有行情的日期早于 锚点-N天 视为失效 (默认 30)")
    parser.add_argument("--dry-run", action="store_true", help="只打印统计, 不写文件")
    args = parser.parse_args()

    try:
        codes, stats = build(as_of=args.as_of, industry=args.industry,
                             active_within_days=args.active_within_days)
    except Exception as exc:  # noqa: BLE001 - 日历缺失等, 让上层沿用旧池
        print(f"❌ 基础池构建失败: {exc}")
        return 1
    print(f"全市场标的: {stats['universe']}  (锚点 {stats['anchor']}, 失效阈值 {stats['cutoff']})")
    print(f"剔除明细: {stats['dropped']}")
    print(f"ST 剔除候选: {stats['st_codes']} 只（点阵日历, as_of={stats['anchor']}）")
    print(f"基础池: {stats['kept']} 只 (industry={stats['industry']})")

    if not codes:
        print("❌ 结果为空, 不写文件 (避免 predict 读到空池)")
        return 1
    if args.dry_run:
        print("[dry-run] 未写文件")
        return 0

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(codes) + "\n", encoding="utf-8")
    print(f"✅ 已写入 {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
