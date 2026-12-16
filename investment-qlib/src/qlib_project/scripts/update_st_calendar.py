"""ST 日历更新：新浪全市场快照（主源）+ tushare `namechange`（可选补洞）→ st_daily_snapshots.parquet → st_calendar.parquet。

主源（默认）: 新浪实时行情快照 `ak.stock_zh_a_spot()`，筛名称含 ST/退 的票作为「当日 ST 名单」，
追加进 `st_daily_snapshots.parquet`（和 2016-08-09~2026-08-26 的历史逐日快照同一张表），
再压缩成区间日历。免费、免 token、无频率限制。快照只能取「今天」，不能回溯，所以靠每周存档积累。

补洞（可选）: tushare `namechange`（直连官方），120 积分限 1 次/小时、5 次/天，只用于补齐
历史上没有快照的日期区间（2016-08 之前或快照断档）。

用法:
    python -m qlib_project.scripts.update_st_calendar               # 抓新浪当日快照 + 重建日历（流水线每周一跑）
    python -m qlib_project.scripts.update_st_calendar --tushare      # 用 tushare namechange 增量补洞 + 重建
    python -m qlib_project.scripts.update_st_calendar --full         # 全量拉 namechange（按年切片）
    python -m qlib_project.scripts.update_st_calendar --import-snapshots <dir>   # 一次性迁移历史每日 CSV
    python -m qlib_project.scripts.update_st_calendar --build-only   # 只重建日历（不联网）

凭据: 环境变量 TUSHARE_TOKEN 优先，否则读 investment-qlib/.env 或仓库根 config.ini [secrets]。
网络: 直连官方 https://api.tushare.pro（已废弃旧容器脚本里的第三方代理 tuaremax.top）。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

from qlib_project.constants import DATA_PATH, ST_CALENDAR, ST_DATA_DIR, ST_NAMECHANGE_RAW, ST_SNAPSHOT_RAW, ST_UPDATE_STATE
from qlib_project.select.st_calendar import load_namechange, rebuild_calendar
from qlib_project.utils.secrets import get_secret

TUSHARE_API = "http://api.tushare.pro"
NCFIELDS = "ts_code,name,start_date,end_date,ann_date,change_reason"
MAX_ROWS = 10000          # namechange 单次返回上限
LOOKBACK_DAYS = 45        # 增量回看窗口（重看已拉过的公告，去重靠主键）


def _token() -> str:
    tok = os.environ.get("TUSHARE_TOKEN") or get_secret("TUSHARE_TOKEN")
    if not tok:
        raise RuntimeError("缺少 TUSHARE_TOKEN（config.ini [secrets] 或环境变量）")
    return tok


def _call(api_name: str, params: dict | None = None, fields: str = "", token: str | None = None,
          timeout: int = 60) -> list[dict]:
    """调 tushare 官方 HTTP 接口，返回行列表；失败抛 RuntimeError（带上游 msg）。"""
    body = json.dumps({"api_name": api_name, "token": token or _token(),
                       "params": params or {}, "fields": fields}).encode()
    req = urllib.request.Request(TUSHARE_API, data=body, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            j = json.loads(r.read().decode())
    except urllib.error.URLError as exc:
        raise RuntimeError(f"tushare 网络错误: {exc}") from exc
    if j.get("code") != 0:
        raise RuntimeError(f"tushare {api_name} 失败 code={j.get('code')} msg={j.get('msg')}")
    d = j.get("data") or {}
    cols, items = d.get("fields") or [], d.get("items") or []
    return [dict(zip(cols, it)) for it in items]


def _fetch_range(s: str, e: str, token: str) -> list[dict]:
    """按公告日期区间拉 namechange；触达单次上限时二分区间重拉。"""
    rows = _call("namechange", {"start_date": s, "end_date": e}, NCFIELDS, token=token)
    if len(rows) >= MAX_ROWS and s < e:
        mid = (pd.Timestamp(s) + (pd.Timestamp(e) - pd.Timestamp(s)) / 2).strftime("%Y%m%d")
        left = _fetch_range(s, mid, token)
        right = _fetch_range((pd.Timestamp(mid) + pd.Timedelta(days=1)).strftime("%Y%m%d"), e, token)
        return left + right
    return rows


def fetch_namechange_incremental(token: str | None = None, full: bool = False) -> pd.DataFrame:
    """拉 namechange 并合并进 st_namechange.parquet。返回本次新增/更新的行数等。"""
    token = token or _token()
    today = datetime.now()
    state = {}
    if Path(ST_UPDATE_STATE).exists():
        try:
            state = json.loads(Path(ST_UPDATE_STATE).read_text())
        except Exception:  # noqa: BLE001
            state = {}

    if full:
        # 按年切片，避免一次 10000 行截断
        chunks = []
        for y in range(1990, today.year + 1):
            s, e = f"{y}0101", f"{y}1231"
            try:
                rs = _fetch_range(s, e, token)
            except RuntimeError as exc:
                print(f"⚠️ {y} 拉取失败: {exc}")
                break
            print(f"  {y}: {len(rs)} 行")
            chunks.extend(rs)
            time.sleep(1.0)
        rows = chunks
    else:
        last = state.get("last_ann_date") or "20260801"
        start = (pd.Timestamp(last) - pd.Timedelta(days=LOOKBACK_DAYS)).strftime("%Y%m%d")
        end = today.strftime("%Y%m%d")
        rows = _fetch_range(start, end, token)
        print(f"增量拉取 namechange 公告日 {start}~{end}: {len(rows)} 行")

    if not rows:
        print("无新记录；仅重建日历")
        return pd.DataFrame()

    new = pd.DataFrame(rows)
    new["start_date"] = pd.to_datetime(new["start_date"], errors="coerce").dt.strftime("%Y-%m-%d")
    new["end_date"] = pd.to_datetime(new["end_date"], errors="coerce").dt.strftime("%Y-%m-%d")
    new["ann_date"] = pd.to_datetime(new["ann_date"], errors="coerce").dt.strftime("%Y-%m-%d")

    old = load_namechange(ST_NAMECHANGE_RAW)
    merged = pd.concat([old, new], ignore_index=True)
    key = ["ts_code", "name", "start_date"]
    merged = merged.drop_duplicates(subset=key, keep="last").sort_values(["ts_code", "start_date"])
    Path(ST_DATA_DIR).mkdir(parents=True, exist_ok=True)
    merged.to_parquet(ST_NAMECHANGE_RAW, index=False)

    last_ann = merged["ann_date"].dropna().max()
    if last_ann:
        state["last_ann_date"] = str(last_ann).replace("-", "")
    state["updated_at"] = today.strftime("%Y-%m-%d %H:%M:%S")
    Path(ST_UPDATE_STATE).write_text(json.dumps(state, ensure_ascii=False, indent=2))
    print(f"namechange 累计 {len(merged)} 行，最新公告日 {state.get('last_ann_date')}")
    return new


def _latest_trade_date(now: datetime | None = None) -> str:
    """取「最近一个已收盘的交易日」：盘前/盘中沿用上一交易日，避免把昨天的名称状态记成今天。"""
    now = now or datetime.now()
    today = now.strftime("%Y-%m-%d")
    cal = DATA_PATH / "calendars" / "day.txt"
    days = [l.strip() for l in open(cal, encoding="utf-8") if l.strip()] if cal.exists() else []
    le = [d for d in days if d <= today]
    if not le:
        return today
    if le[-1] == today and now.hour < 15:
        le = le[:-1]
    return le[-1] if le else today


def _sina_code_to_qlib(code: str) -> tuple[str, str]:
    """新浪代码 (sh600000 / sz000001 / bj920023) → (ts_code, qlib_symbol)。"""
    c = str(code).strip().lower()
    if c[:2] in ("sh", "sz", "bj") and len(c) == 8:
        pre, num = c[:2].upper(), c[2:]
        return f"{num}.{pre}", f"{pre}{num}"
    num = c.upper()
    pre = "SH" if num[0] == "6" else "BJ" if num[0] in "48" or num.startswith("92") else "SZ"
    return f"{num}.{pre}", f"{pre}{num}"


def fetch_sina_snapshot(trade_date: str | None = None) -> pd.DataFrame:
    """抓新浪全市场实时行情，筛出名称含 ST / 退 的票，追加进 st_daily_snapshots.parquet。

    返回当日新增/覆盖的 ST 名单（同 schema：ts_code, name, tradedate, type, type_name, symbol）。
    快照只能取「今天」；若当日已有快照则覆盖（幂等）。
    """
    try:
        import akshare as ak
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError("缺少 akshare（pip install akshare）") from exc

    from qlib_project.select.st_calendar import load_snapshots, _risk_name

    day = trade_date or _latest_trade_date()
    spot = ak.stock_zh_a_spot()          # 约 19s，分 70 页拉全市场
    if spot is None or spot.empty:
        raise RuntimeError("新浪 stock_zh_a_spot 返回空")
    name_col = "名称" if "名称" in spot.columns else spot.columns[1]
    code_col = "代码" if "代码" in spot.columns else spot.columns[0]
    mask = _risk_name(spot[name_col])
    st = spot.loc[mask, [code_col, name_col]].rename(columns={code_col: "code", name_col: "name"})
    parsed = st["code"].map(_sina_code_to_qlib)
    st["ts_code"] = [p[0] for p in parsed]
    st["symbol"] = [p[1] for p in parsed]
    st["tradedate"] = day
    st["type"] = "ST"
    st["type_name"] = "风险警示板"
    new = st[["ts_code", "name", "tradedate", "type", "type_name", "symbol"]].reset_index(drop=True)

    old = load_snapshots() if Path(ST_SNAPSHOT_RAW).exists() else pd.DataFrame(columns=new.columns)
    old = old[old["tradedate"] != day]
    merged = pd.concat([old, new], ignore_index=True)
    merged = merged.drop_duplicates(subset=["ts_code", "tradedate"], keep="last")
    merged = merged.sort_values(["tradedate", "ts_code"]).reset_index(drop=True)
    merged.to_parquet(ST_SNAPSHOT_RAW, index=False)
    main_board = int(new["symbol"].str[:2].isin(["SH", "SZ"]).sum())
    print(f"新浪 ST 快照 {day}: {len(new)} 只（主板 {main_board}）已写入 st_daily_snapshots.parquet，"
          f"累计 {merged['tradedate'].nunique()} 个交易日")
    return new


def import_snapshots(snapshot_dirs: list[str]) -> pd.DataFrame:
    """一次性迁移：把若干目录下的 st_info/{YYYY-MM-DD}.csv 合并成 st_daily_snapshots.parquet。"""
    frames = []
    for d in snapshot_dirs:
        p = Path(d)
        files = sorted(p.glob("*.csv"))
        if not files:
            print(f"⚠️ {p} 下没有 CSV，跳过")
            continue
        for f in files:
            df = pd.read_csv(f, dtype=str)
            if "tradedate" not in df.columns:
                df["tradedate"] = f.stem
            frames.append(df[["ts_code", "name", "tradedate", "type", "type_name", "symbol"]])
        print(f"  {p}: {len(files)} 个文件")
    if not frames:
        raise RuntimeError("没有可导入的 CSV")
    out = pd.concat(frames, ignore_index=True)
    out["tradedate"] = out["tradedate"].str[:10]
    out = out.drop_duplicates(subset=["ts_code", "tradedate"], keep="last")
    out = out.sort_values(["tradedate", "ts_code"]).reset_index(drop=True)
    Path(ST_SNAPSHOT_RAW).parent.mkdir(parents=True, exist_ok=True)
    out.to_parquet(ST_SNAPSHOT_RAW, index=False)
    print(f"st_daily_snapshots.parquet: {len(out)} 行, {out['tradedate'].nunique()} 个交易日, "
          f"{out['tradedate'].min()} ~ {out['tradedate'].max()}, {out['ts_code'].nunique()} 只标的")
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="更新/重建 ST 日历（默认源: 新浪当日快照；tushare namechange 可选补洞）")
    ap.add_argument("--tushare", action="store_true", help="用 tushare namechange 增量补洞（受 1 次/小时限速）")
    ap.add_argument("--full", action="store_true", help="全量拉 namechange（按年切片）")
    ap.add_argument("--import-snapshots", nargs="+", default=None, help="迁移历史每日快照 CSV 目录")
    ap.add_argument("--build-only", action="store_true", help="只重建日历，不联网")
    ap.add_argument("--date", default=None, help="快照归属交易日 YYYY-MM-DD（默认=最近已收盘交易日）")
    args = ap.parse_args()

    if args.import_snapshots:
        import_snapshots(args.import_snapshots)

    if not args.build_only:
        if args.tushare or args.full:
            try:
                fetch_namechange_incremental(full=args.full)
            except RuntimeError as exc:
                print(f"⚠️ namechange 拉取失败: {exc}")
                print("   继续用本地已有数据重建日历")
        else:
            try:
                fetch_sina_snapshot(trade_date=args.date)
            except Exception as exc:  # noqa: BLE001 - 联网失败只告警，日历仍按本地重建
                print(f"⚠️ 新浪 ST 快照失败（沿用本地已有快照继续重建）: {exc}")

    cal = rebuild_calendar()
    print(f"✅ st_calendar.parquet: {len(cal)} 段区间 | 来源: {cal['source'].value_counts().to_dict() if len(cal) else {}}")
    if len(cal):
        print(f"   覆盖日期 {cal['start_date'].min()} ~ {cal['end_date'].max()}（空 end=至今）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
