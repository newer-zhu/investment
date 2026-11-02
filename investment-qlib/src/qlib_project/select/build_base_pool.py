"""生成基础股票池 `my_base_pool.txt`（主板 ∩ 非 ST ∩ 未退市，可选行业过滤）。

基础池只做"静态资格"过滤，**不含**任何动态量价条件（那是 select_trend.filter_by_trend 每周做的事）。
`trend_strategy.predict_day` / `roll_train` 以它作为候选全集；文件缺失时会退回全市场扫描，既慢
又让实盘口径与回测不一致，所以这个脚本应当按周/月跑一次。

用法:
  python -m qlib_project.select.build_base_pool                 # 主板 + 非ST，写文件
  python -m qlib_project.select.build_base_pool --industry tech # 再叠加科技行业过滤
  python -m qlib_project.select.build_base_pool --dry-run       # 只统计不写文件
  python -m qlib_project.select.build_base_pool --as-of 2026-06-30  # 用当时生效的 ST 快照（回测复现）
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

from qlib_project.constants import BASE_POOL, DATA_PATH, TECH_KEYWORDS
from qlib_project.select.select_trend import _MAINBOARD_RE
from qlib_project.utils.util import is_industry, tushare_to_qlib

ALL_INSTRUMENTS = DATA_PATH / "instruments" / "all.txt"
STOCK_BASIC = DATA_PATH.parents[1] / "cache" / "stock_basic.csv"   # data/cache/stock_basic.csv
ST_INFO_DIR = DATA_PATH.parent / "st_info"                          # data/source/st_info

# 名称里出现这些字样的直接剔除（ST/*ST/退市整理）
_EXCLUDE_NAME_TOKENS = ("ST", "退")


def load_universe(path: Path = ALL_INSTRUMENTS) -> dict[str, str]:
    """qlib instruments 文件: 代码 / 起始日 / 结束日，返回 {代码: 最后有数据的日期}。"""
    universe: dict[str, str] = {}
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            parts = line.split()
            if parts:
                universe[parts[0].strip().upper()] = parts[2] if len(parts) >= 3 else ""
    return universe


def load_basic(path: Path = STOCK_BASIC) -> pd.DataFrame:
    """stock_basic 缓存 (ts_code / name / market / industry / delist_date)。"""
    if not path.exists():
        print(f"⚠️ 缺少 {path}, 将只按代码规则判断主板与 ST")
        return pd.DataFrame(columns=["qlib_code", "name", "market", "industry", "delist_date"])
    df = pd.read_csv(path, dtype=str, encoding="utf-8-sig", keep_default_na=False)
    df["qlib_code"] = df["ts_code"].map(tushare_to_qlib)
    for col in ("name", "market", "industry", "delist_date"):
        if col not in df.columns:
            df[col] = ""
    return df[["qlib_code", "name", "market", "industry", "delist_date"]]


def load_st_codes(as_of: str | None = None) -> set[str]:
    """取 <= as_of 的最近一份 ST 快照（无快照时返回空集，不阻断流程）。"""
    if not ST_INFO_DIR.exists():
        return set()
    snapshots = sorted(p.stem for p in ST_INFO_DIR.glob("*.csv"))
    if as_of:
        usable = [s for s in snapshots if s <= as_of]
        snapshots = usable[-1:] if usable else []
    elif snapshots:
        snapshots = snapshots[-1:]
    codes: set[str] = set()
    for day in snapshots:
        df = pd.read_csv(ST_INFO_DIR / f"{day}.csv", dtype=str)
        if "ts_code" in df.columns:
            codes |= {tushare_to_qlib(c) for c in df["ts_code"].dropna()}
    return codes


def build(as_of: str | None = None, industry: str = "all",
          active_within_days: int = 30) -> tuple[list[str], dict]:
    universe = load_universe()
    basic = load_basic()
    st_codes = load_st_codes(as_of)
    basic_map = basic.set_index("qlib_code").to_dict("index") if not basic.empty else {}

    # 长期无行情的标的 (退市/停牌多年) 不进入基础池: end 日期早于锚点 - N 天即视为失效
    anchor = as_of or max((end for end in universe.values() if end), default="")
    cutoff = ""
    if anchor:
        cutoff = (pd.Timestamp(anchor) - pd.Timedelta(days=active_within_days)).strftime("%Y-%m-%d")

    kept, dropped = [], {"长期无行情": 0, "非主板": 0, "ST/退市": 0, "已退市": 0, "非目标行业": 0}
    for code, last_day in universe.items():
        if cutoff and last_day and last_day < cutoff:
            dropped["长期无行情"] += 1
            continue
        if not _MAINBOARD_RE.match(code):
            dropped["非主板"] += 1
            continue
        info = basic_map.get(code)
        if info is None:
            # 基础信息缺失时保守保留, 只靠代码规则与 ST 名单判断
            if code in st_codes:
                dropped["ST/退市"] += 1
                continue
            kept.append(code)
            continue
        name = str(info.get("name") or "")
        if any(token in name.upper() for token in _EXCLUDE_NAME_TOKENS) or code in st_codes:
            dropped["ST/退市"] += 1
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
        "st_snapshot_codes": len(st_codes),
    }
    return sorted(set(kept)), stats


def main() -> int:
    parser = argparse.ArgumentParser(description="生成基础股票池 my_base_pool.txt")
    parser.add_argument("--as-of", default=None, help="ST 快照基准日 YYYY-MM-DD (默认最新)")
    parser.add_argument("--industry", choices=["all", "tech"], default="all",
                        help="all=纯主板; tech=叠加 TECH_KEYWORDS 行业过滤")
    parser.add_argument("--out", default=str(BASE_POOL), help="输出路径")
    parser.add_argument("--active-within-days", type=int, default=30,
                        help="最后有行情的日期早于 锚点-N天 视为失效 (默认 30)")
    parser.add_argument("--dry-run", action="store_true", help="只打印统计, 不写文件")
    args = parser.parse_args()

    codes, stats = build(as_of=args.as_of, industry=args.industry,
                         active_within_days=args.active_within_days)
    print(f"全市场标的: {stats['universe']}  (锚点 {stats['anchor']}, 失效阈值 {stats['cutoff']})")
    print(f"剔除明细: {stats['dropped']}")
    print(f"ST 剔除: {stats['st_snapshot_codes']} 只")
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
