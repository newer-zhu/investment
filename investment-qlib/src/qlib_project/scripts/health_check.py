"""流水线健康自检: 回答"昨晚到底跑没跑、数据推没推进、账本跟没跟上"。

设计原则: **不依赖 qlib**, 只读文件系统, 秒级返回, 适合挂定时任务。
所有判定基于"最近一个应该已经收盘的交易日"这个概念:
  - 22:00 之后, 今天若是交易日 → 期望数据推进到今天
  - 22:00 之前, 期望数据推进到上一个交易日
这样白天手动跑也不会因为"今天还没收盘"而误报。

用法:
    python -m qlib_project.scripts.health_check            # 人类可读
    python -m qlib_project.scripts.health_check --json     # 单行 JSON, 给脚本消费
    python -m qlib_project.scripts.health_check --email    # 异常时发邮件(config.ini [email])

退出码: 0 = ok, 1 = warn, 2 = error
"""
import argparse
import json
import sys
from datetime import date, datetime

from qlib_project.constants import (DATA_PATH, PROJECT_ROOT, TREND_NAV_FILE,
                                    TREND_POSITIONS_FILE, TREND_PREDICTIONS_DIR)


GATE_LOG_GLOB = "daily_gate_*.log"
LOGS_DIR = PROJECT_ROOT / "logs"


def _read_calendar():
    """读 qlib bin 的交易日历 (纯文本, 一行一个交易日)。读不到返回 []。"""
    p = DATA_PATH / "calendars" / "day.txt"
    if not p.exists():
        return []
    try:
        return [ln.strip() for ln in p.read_text(encoding="utf-8").splitlines()
                if ln.strip()]
    except Exception:
        return []


def _latest_gate_log(logs_dir):
    """最新闸门日志的 (日期字符串, 修改时间)。"""
    files = sorted(logs_dir.glob(GATE_LOG_GLOB))
    if not files:
        return None, None
    f = files[-1]
    stem = f.stem.replace("daily_gate_", "")
    d = f"{stem[:4]}-{stem[4:6]}-{stem[6:8]}" if len(stem) == 8 else None
    return d, datetime.fromtimestamp(f.stat().st_mtime)


def _latest_picks():
    if not TREND_PREDICTIONS_DIR.exists():
        return None, None
    csvs = sorted(TREND_PREDICTIONS_DIR.glob("trend_picks_*.csv"))
    if not csvs:
        return None, None
    f = csvs[-1]
    return f.stem.replace("trend_picks_", ""), datetime.fromtimestamp(f.stat().st_mtime)


def _predict_pause_state():
    """最近一次预测日志: (日期, 是否属于"按规则不出推荐")。

    闸门关闭、熔断触发都会写 "本次无推荐", 这两种情况没有 csv 是正常的,
    不该天天报 WARN —— 告警一旦变成背景噪音就没人看了。
    """
    files = sorted(LOGS_DIR.glob("daily_predict_*.log"))
    if not files:
        return None, None
    f = files[-1]
    stem = f.stem.replace("daily_predict_", "")
    d = f"{stem[:4]}-{stem[4:6]}-{stem[6:8]}" if len(stem) == 8 else None
    try:
        txt = f.read_text(encoding="utf-8", errors="ignore")
    except Exception:
        return d, None
    return d, ("本次无推荐" in txt or "熔断触发" in txt)


def _nav_last():
    if not TREND_NAV_FILE.exists():
        return None, None
    try:
        lines = TREND_NAV_FILE.read_text(encoding="utf-8").strip().splitlines()
        if len(lines) < 2:
            return None, None
        return lines[-1].split(",")[0], datetime.fromtimestamp(
            TREND_NAV_FILE.stat().st_mtime)
    except Exception:
        return None, None


def _positions_updated():
    if not TREND_POSITIONS_FILE.exists():
        return None, None
    try:
        st = json.loads(TREND_POSITIONS_FILE.read_text(encoding="utf-8"))
        return st.get("updated_at"), datetime.fromtimestamp(
            TREND_POSITIONS_FILE.stat().st_mtime)
    except Exception:
        return None, None


def _expected_trading_day(cal, now=None):
    """最近一个"已收盘且流水线应已跑完"的交易日。"""
    now = now or datetime.now()
    if not cal:
        return None
    today_str = now.strftime("%Y-%m-%d")
    cutoff = today_str if now.hour >= 22 else None
    if cutoff is None:
        prior = [d for d in cal if d < today_str]
        return prior[-1] if prior else None
    eligible = [d for d in cal if d <= cutoff]
    return eligible[-1] if eligible else None


def _days_between(a, b):
    try:
        return abs((date.fromisoformat(a) - date.fromisoformat(b)).days)
    except Exception:
        return None


def collect(now=None):
    """汇总所有检查项, 返回 (payload, level)。level: ok/warn/error。"""
    now = now or datetime.now()

    cal = _read_calendar()
    cal_last = cal[-1] if cal else None
    expected = _expected_trading_day(cal, now)
    gate_date, gate_mtime = _latest_gate_log(LOGS_DIR)
    picks_date, picks_mtime = _latest_picks()
    nav_date, nav_mtime = _nav_last()
    pos_updated, pos_mtime = _positions_updated()

    checks = []

    def add(name, status, detail):
        checks.append({"name": name, "status": status, "detail": detail})

    if not cal:
        add("calendar", "error", "读不到 qlib 交易日历 (data/source/qlib_bin/calendars/day.txt)")
    elif expected and cal_last and cal_last < expected:
        add("data_freshness", "error",
            f"行情只到 {cal_last}, 期望已推进到 {expected} (落后 {_days_between(cal_last, expected)} 天)")
    else:
        add("data_freshness", "ok", f"行情末行 {cal_last} (期望 {expected or 'n/a'})")

    if gate_mtime is None:
        add("gate_run", "warn", "没有 daily_gate_*.log, 闸门预检可能从未由定时任务跑过")
    else:
        gap = (now - gate_mtime).days
        if gap >= 3:
            add("gate_run", "warn", f"最近一次闸门预检在 {gate_date} ({gap} 天前)")
        else:
            add("gate_run", "ok", f"最近闸门预检 {gate_date}")

    if expected and gate_date and gate_date < expected:
        add("gate_freshness", "warn",
            f"闸门日志停在 {gate_date}, 但期望已有 {expected} 的记录")

    if picks_date is None:
        add("picks", "warn", "没有任何 trend_picks_*.csv")
    elif cal_last and picks_date < cal_last:
        pause_date, paused = _predict_pause_state()
        lag = _days_between(picks_date, cal_last)
        if paused and pause_date == cal_last:
            add("picks", "ok",
                f"最新推荐 {picks_date}; {cal_last} 按规则不出推荐 (闸门关 / 熔断), 属正常")
        else:
            add("picks", "warn" if lag and lag > 3 else "ok",
                f"最新推荐 {picks_date}, 行情末行 {cal_last} (落后 {lag} 天)")
    else:
        add("picks", "ok", f"最新推荐 {picks_date}")

    if nav_date is None:
        add("nav", "warn", "nav.csv 不存在, 跑 update_nav 生成")
    elif cal_last and nav_date < cal_last:
        lag = _days_between(nav_date, cal_last)
        add("nav", "warn" if lag and lag > 1 else "ok",
            f"净值账本停在 {nav_date}, 行情已到 {cal_last}"
            f"{'' if lag and lag <= 1 else ' → 需要跑 update_nav'}")
    else:
        add("nav", "ok", f"净值账本 {nav_date}")

    if pos_updated is None:
        add("positions", "warn", "trend_positions.json 没有 updated_at")
    else:
        lag = _days_between(pos_updated, cal_last) if cal_last else None
        if lag is not None and lag > 10:
            add("positions", "warn", f"持仓账本 {pos_updated} 已 {lag} 天未更新 (空仓? 忘了记?)")
        else:
            add("positions", "ok", f"持仓账本 {pos_updated}")

    worst = "ok"
    for c in checks:
        if c["status"] == "error":
            worst = "error"
            break
        if c["status"] == "warn":
            worst = "warn"

    payload = {
        "checked_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "level": worst,
        "calendar_last": cal_last,
        "expected_day": expected,
        "gate_last": gate_date,
        "picks_last": picks_date,
        "nav_last": nav_date,
        "positions_updated": pos_updated,
        "checks": checks,
    }
    return payload, worst


def _render(payload):
    icon = {"ok": "✓", "warn": "!", "error": "✗"}
    lines = [f"健康检查 {payload['checked_at']}  总体 {payload['level'].upper()}"]
    for c in payload["checks"]:
        lines.append(f"  [{icon.get(c['status'], '?')}] {c['name']:<16} {c['detail']}")
    return "\n".join(lines)


def _send_email(payload):
    try:
        from qlib_project.utils.util import load_config_from_ini, send_email
        from qlib_project.constants import CONFIG_PATH
        cfg = load_config_from_ini("email", path=str(CONFIG_PATH))
        to = cfg.get("to_emails") or cfg.get("to_email")
        if not to:
            return "未配置收件人, 跳过邮件"
        body = "<pre>" + _render(payload) + "</pre>"
        send_email(f"[量化] 健康检查 {payload['level'].upper()} "
                   f"{payload['checked_at'][:10]}", body, to)
        return "已发送"
    except Exception as e:
        return f"邮件发送失败: {e}"


def main():
    ap = argparse.ArgumentParser(description="流水线健康自检")
    ap.add_argument("--json", action="store_true", help="只输出单行 JSON")
    ap.add_argument("--email", action="store_true", help="非 ok 时发邮件")
    args = ap.parse_args()

    payload, level = collect()
    if args.json:
        print(json.dumps(payload, ensure_ascii=False))
    else:
        print(_render(payload))

    if args.email and level != "ok":
        print(f"\n邮件: {_send_email(payload)}")

    return {"ok": 0, "warn": 1, "error": 2}[level]


if __name__ == "__main__":
    sys.exit(main())
