"""点阵（point-in-time）ST 日历：任意交易日该票是否属于风险警示 / 退市整理。

背景
----
原先的 ST 过滤靠一份冻结在 2026-08-26 的 `stock_st` 快照，贴到 2025 年全年上属于
双向前视。现在改为维护一张「区间表」`data/source/st_info/st_calendar.parquet`：

    ts_code, symbol, name, start_date, end_date, source

- `start_date` / `end_date` 都是**生效日**（闭区间；`end_date` 为空 = 至今有效）。
- 查询某天 `as_of` 是否风险警示：取覆盖该日的区间（`start_date <= as_of <= end_date`）。
- `name` 含 `ST`（覆盖 *ST / SST / GST）或 `退`（退市整理期）即视为风险标的。

数据来源（两层）
----------------
1. **历史逐日快照**（`st_daily_snapshots.parquet`，2016-08-09 ~ 2026-08-26，2415 个交易日）：
   当年用 tushare `stock_st` 拉的「风险警示板」名单。原先散落在 dolt 本地分支
   `feature/is_st` 的 `ts_st_info` 表（337,072 行）与容器 `/investment_data/tushare/st_info/*.csv`
   逐行一致，2026-12-15 合并到此文件，dolt 分支与容器目录均已清理。
2. **之后的前向状态**（以 2026-08-26 快照为基准，用 tushare `namechange` 事件推进）：
   事件字段 `(ts_code, name, start_date, end_date, ann_date, change_reason)` 是名称生效区间。
   生效日 = `start_date`——**不能用 `ann_date`（公告日）**，公告日早于生效日，用它会提前知道戴帽。
   推进规则：某天某票有覆盖该日的名称事件 → 按事件名称判 ST；没有事件 → 沿用基准快照的
   在册状态（ST 名单里的一直 ST，除非出现撤销事件）。这样即使只拉增量事件也不会把"一直 ST
   没改过名"的票丢掉。

用法
----
    from qlib_project.select.st_calendar import st_codes_on
    codes = st_codes_on("2025-12-31")      # -> {"SH600000", ...}
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

from qlib_project.constants import ST_CALENDAR, ST_DATA_DIR, ST_SNAPSHOT_RAW, ST_NAMECHANGE_RAW

DATE_FMT = "%Y-%m-%d"
_CAL_COLS = ["ts_code", "symbol", "name", "start_date", "end_date", "source"]
_DAILY_COLS = ["tradedate", "ts_code", "symbol", "name"]


def _fmt(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s).dt.strftime(DATE_FMT)


def _risk_name(names: pd.Series) -> pd.Series:
    """名称是否属于风险警示（ST/*ST/SST/GST）或退市整理（含"退"）。"""
    u = names.fillna("").astype(str).str.upper()
    return u.str.contains("ST") | u.str.contains("退")


def load_snapshots(path: Path = ST_SNAPSHOT_RAW) -> pd.DataFrame:
    """读历史逐日 ST 快照（tradedate, ts_code, symbol, name, type, type_name）。"""
    df = pd.read_parquet(path)
    df["tradedate"] = _fmt(df["tradedate"])
    return df


def load_namechange(path: Path = ST_NAMECHANGE_RAW) -> pd.DataFrame:
    """读 tushare namechange 原始事件表；缺文件时返回空表。"""
    if not Path(path).exists():
        return pd.DataFrame(columns=["ts_code", "name", "start_date", "end_date", "ann_date", "change_reason"])
    df = pd.read_parquet(path)
    for c in ("start_date", "end_date", "ann_date"):
        if c in df.columns:
            df[c] = df[c].replace("", pd.NA)
            df[c] = pd.to_datetime(df[c], errors="coerce").dt.strftime(DATE_FMT)
    return df


def _calendar_days(lo: str, hi: str) -> list[str]:
    """[lo, hi] 内的交易日（优先 qlib 日历；读不到返回空，由调用方兜底）。"""
    try:
        from qlib_project.constants import DATA_PATH

        cal_file = Path(DATA_PATH) / "calendars" / "day.txt"
        days = [l.strip()[:10] for l in cal_file.read_text().splitlines() if l.strip()]
    except Exception:  # noqa: BLE001
        return []
    return [d for d in days if lo <= d <= hi]


def _compress_daily(daily: pd.DataFrame, days: list[str], source: str) -> pd.DataFrame:
    """把逐日状态压成区间：同一 (ts_code, name) 在交易日历上连续出现 → 一个闭区间。"""
    if daily.empty:
        return pd.DataFrame(columns=_CAL_COLS)
    d = daily.copy()
    day_idx = {x: i for i, x in enumerate(days)}
    d["idx"] = d["tradedate"].map(day_idx)
    d = d[d["idx"].notna()].copy()
    if d.empty:
        return pd.DataFrame(columns=_CAL_COLS)
    d["idx"] = d["idx"].astype(int)
    d = d.sort_values(["ts_code", "name", "idx"]).reset_index(drop=True)
    grp = d.groupby(["ts_code", "name"], sort=False)["idx"]
    new_run = (grp.diff().fillna(1) != 1).astype(int)
    d["run"] = new_run.groupby([d["ts_code"], d["name"]]).cumsum()
    agg = d.groupby(["ts_code", "name", "run"], as_index=False).agg(
        symbol=("symbol", "first"),
        start_date=("tradedate", "min"),
        end_date=("tradedate", "max"),
    )
    agg["source"] = source
    return agg[_CAL_COLS].sort_values(["start_date", "ts_code"]).reset_index(drop=True)


def intervals_from_snapshots(snap: pd.DataFrame | None = None,
                             days: list[str] | None = None) -> pd.DataFrame:
    """把逐日快照压成区间。

    - 缺快照的交易日用**上一个有快照的交易日**名单顺延补全（全区间 2439 个交易日缺 25 天）；
    - 同一 (ts_code, name) 连续出现合并；贴内名称 ST → *ST 会切成两段。
    """
    if snap is None:
        snap = load_snapshots()
    snap = snap.copy()
    snap["tradedate"] = _fmt(snap["tradedate"])
    lo, hi = snap["tradedate"].min(), snap["tradedate"].max()
    if days is None:
        days = _calendar_days(lo, hi) or sorted(snap["tradedate"].unique())
    by_date = {d: g[["ts_code", "symbol", "name"]] for d, g in snap.groupby("tradedate")}

    frames = []
    last = None
    for d in days:
        cur = by_date.get(d)
        if cur is not None:
            last = cur
        if last is not None:
            x = last.copy()
            x["tradedate"] = d
            frames.append(x)
    if not frames:
        return pd.DataFrame(columns=_CAL_COLS)
    full = pd.concat(frames, ignore_index=True)
    return _compress_daily(full, days, "snapshot")


def _events_after(nc: pd.DataFrame, boundary: str) -> pd.DataFrame:
    """整理 namechange 事件：只留生效区间结束于 boundary 之后（或至今）的记录。"""
    cols = ["ts_code", "symbol", "name", "start_date", "end_date"]
    if nc is None or nc.empty:
        return pd.DataFrame(columns=cols)
    df = nc.copy()
    df["name"] = df["name"].fillna("").astype(str)
    df["start_date"] = pd.to_datetime(df["start_date"], errors="coerce").dt.strftime(DATE_FMT)
    df["end_date"] = pd.to_datetime(df["end_date"], errors="coerce").dt.strftime(DATE_FMT)
    df = df[df["start_date"].notna()].copy()
    df = df[df["end_date"].isna() | (df["end_date"] >= boundary)].copy()
    df["symbol"] = (df["ts_code"].str[7:9] + df["ts_code"].str[0:6]).str.upper()
    return df[cols + (["change_reason"] if "change_reason" in df.columns else [])]


def intervals_from_namechange(nc: pd.DataFrame | None,
                              snap: pd.DataFrame | None = None,
                              snap_max: str | None = None,
                              end_date: str | None = None) -> pd.DataFrame:
    """以 snap_max 当日快照为基准，用 namechange 事件逐日推进到 end_date，再压成区间。

    - 事件覆盖该日 → 按事件名称判风险（含 ST / 退）；
    - 无事件覆盖 → 沿用基准日状态 = 是否在当日快照名单里。
    """
    if snap is None or snap_max is None:
        return pd.DataFrame(columns=_CAL_COLS)
    base = snap[snap["tradedate"] == snap_max][["ts_code", "symbol", "name"]]
    if base.empty:
        return pd.DataFrame(columns=_CAL_COLS)
    base_map = {r.ts_code: (r.symbol, r.name) for r in base.itertuples()}

    end_date = end_date or pd.Timestamp.today().strftime(DATE_FMT)
    days = _calendar_days((pd.Timestamp(snap_max) + pd.Timedelta(days=1)).strftime(DATE_FMT), end_date)
    if not days:
        return pd.DataFrame(columns=_CAL_COLS)

    ev = _events_after(nc, snap_max) if nc is not None else pd.DataFrame(
        columns=["ts_code", "symbol", "name", "start_date", "end_date"])
    by_code: dict[str, list[tuple[str, str | None, str, str]]] = {}
    for r in ev.itertuples():
        by_code.setdefault(r.ts_code, []).append((r.start_date, r.end_date if isinstance(r.end_date, str) else None, r.name, r.symbol))

    frames = []
    for d in days:
        rows = []
        covered = set()
        for ts_code, recs in by_code.items():
            active = None
            for sd, ed, nm, sb in recs:
                if sd <= d and (ed is None or ed >= d):
                    if active is None or sd >= active[0]:
                        active = (sd, nm, sb)
            if active is not None:
                covered.add(ts_code)
                if _risk_name(pd.Series([active[1]])).iloc[0]:
                    rows.append((d, ts_code, active[2], active[1]))
        for ts_code, (sb, nm) in base_map.items():
            if ts_code not in covered:
                rows.append((d, ts_code, sb, nm))
        if rows:
            frames.append(pd.DataFrame(rows, columns=_DAILY_COLS))

    if not frames:
        return pd.DataFrame(columns=_CAL_COLS)
    daily = pd.concat(frames, ignore_index=True)
    return _compress_daily(daily, days, "namechange")


def rebuild_calendar(out_path: Path = ST_CALENDAR,
                     snap_path: Path = ST_SNAPSHOT_RAW,
                     nc_path: Path = ST_NAMECHANGE_RAW,
                     end_date: str | None = None) -> pd.DataFrame:
    """重建 st_calendar.parquet = 快照区间（≤ snapshot 末日） + namechange 推进区间（之后）。"""
    snap = load_snapshots(snap_path) if Path(snap_path).exists() else None
    parts = []
    snap_max = None
    if snap is not None and not snap.empty:
        parts.append(intervals_from_snapshots(snap))
        snap_max = snap["tradedate"].max()
    if snap_max:
        nc = load_namechange(nc_path)
        if not nc.empty:
            fwd = intervals_from_namechange(nc, snap=snap, snap_max=snap_max, end_date=end_date)
            if not fwd.empty:
                # 模拟末日仍在册的区间视为“至今有效”（end_date 留空），下次重建再按新事件收口
                last_day = fwd["end_date"].max()
                fwd.loc[fwd["end_date"] == last_day, "end_date"] = pd.NA
                parts.append(fwd)

    if parts:
        cal = pd.concat(parts, ignore_index=True)
        cal = cal.drop_duplicates(subset=["ts_code", "name", "start_date", "end_date", "source"])
    else:
        cal = pd.DataFrame(columns=_CAL_COLS)
    cal = cal.sort_values(["start_date", "end_date", "ts_code"]).reset_index(drop=True)

    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    cal.to_parquet(out_path, index=False)
    return cal


def load_calendar(path: Path = ST_CALENDAR) -> pd.DataFrame:
    if not Path(path).exists():
        raise FileNotFoundError(
            f"缺少 ST 日历 {path}：先跑 `python -m qlib_project.scripts.update_st_calendar`"
        )
    df = pd.read_parquet(path)
    df["start_date"] = pd.to_datetime(df["start_date"]).dt.strftime(DATE_FMT)
    df["end_date"] = pd.to_datetime(df["end_date"], errors="coerce").dt.strftime(DATE_FMT)
    df["end_date"] = df["end_date"].where(pd.notna(df["end_date"]), pd.NA)
    return df


def calendar_last_coverage(cal: pd.DataFrame | None = None) -> str | None:
    """日历覆盖到的最后日期；有 open 区间（end_date 为空）时返回 None 表示覆盖至今。"""
    if cal is None:
        cal = load_calendar()
    if cal.empty:
        return ""
    if cal["end_date"].isna().any():
        return None
    return cal["end_date"].max()


def st_codes_on(as_of: str | None = None, cal: pd.DataFrame | None = None) -> set[str]:
    """as_of 当日属于风险警示 / 退市整理的 qlib 代码集合（如 SH600000）。"""
    if cal is None:
        cal = load_calendar()
    if as_of is None:
        as_of = pd.Timestamp.today().strftime(DATE_FMT)
    as_of = str(as_of)[:10]
    m = (cal["start_date"] <= as_of) & (cal["end_date"].isna() | (cal["end_date"] >= as_of))
    return set(cal.loc[m, "symbol"].unique())
