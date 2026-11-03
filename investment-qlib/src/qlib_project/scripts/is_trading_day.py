"""判断"今天是不是 A 股交易日" —— 给 run_daily_pipeline.sh 做启动前短路。

判定顺序:
  1) 周末 → 非交易日
  2) qlib 交易日历 (data/source/qlib_bin/calendars/day.txt) 已覆盖到今天 → 以它为准
     (日历由 dump_qlib_bin 产出, 是数据侧的真实口径, 比任何外部假期表都准)
  3) 日历还没更新到今天 (正常情况: 22:00 跑 dump 之前) → 退回 holidays.CN 公休日判断

输出约定 (给 shell 消费):
  倒数第二行是人看的理由, 最后一行是机器看的裁决:
      TRADING_DAY / NOT_TRADING_DAY
  进程退出码恒为 0 —— 由 shell 读最后一行决定跑不跑。这样即使本模块自身
  崩了 (导入失败/语法错误), shell 读到的也不是 NOT_TRADING_DAY, 流水线照跑。
  原则: 宁可多跑一次空流水线, 不能漏掉一个交易日。
"""

from __future__ import annotations

import argparse
import sys
from datetime import date

from qlib_project.constants import DATA_PATH

CALENDAR_FILE = DATA_PATH / "calendars" / "day.txt"

TRADING = "TRADING_DAY"
NOT_TRADING = "NOT_TRADING_DAY"


def load_calendar() -> tuple[set[date], date | None]:
    """读 qlib 日历, 返回 (日期集合, 最后一个日期)。读不到返回 (空集, None)。"""
    days: set[date] = set()
    try:
        with CALENDAR_FILE.open("r", encoding="utf-8") as f:
            for line in f:
                s = line.strip()
                if not s:
                    continue
                try:
                    days.add(date.fromisoformat(s[:10]))
                except ValueError:
                    continue
    except OSError:
        return set(), None
    return days, (max(days) if days else None)


def check(today: date | None = None) -> tuple[bool, str]:
    """返回 (是否交易日, 理由)。任何异常都不抛, 一律按交易日处理。"""
    today = today or date.today()

    if today.weekday() >= 5:
        return False, f"[交易日判断] {today} 是周末"

    try:
        days, last = load_calendar()
    except Exception as exc:                       # 理论上不会到, 兜底
        return True, f"[交易日判断] 日历读取异常 {exc!r}, 按交易日处理"

    if last is not None and last >= today:
        if today in days:
            return True, f"[交易日判断] {today} 在 qlib 日历内 (日历已到 {last})"
        return False, f"[交易日判断] {today} 不在 qlib 日历内 (日历已到 {last})"

    # 日历还没到今天 (dump 之前), 用法定节假日兜底
    try:
        import holidays
        if today in holidays.CN(years=today.year):
            return False, f"[交易日判断] {today} 是法定节假日 (日历未覆盖, 兜底判定)"
        coverage = f"日历仅到 {last}" if last else "日历缺失"
        return True, f"[交易日判断] {today} 工作日且非节假日 ({coverage}, 兜底判定)"
    except Exception as exc:
        return True, f"[交易日判断] {today} 无法判断 ({exc!r}), 按交易日处理"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="今天是否 A 股交易日")
    parser.add_argument("--date", help="指定日期 YYYY-MM-DD (调试用, 默认今天)")
    args = parser.parse_args(argv)

    target = None
    if args.date:
        try:
            target = date.fromisoformat(args.date)
        except ValueError:
            print(f"[交易日判断] 日期格式不对: {args.date}, 按今天处理", file=sys.stderr)

    trading, reason = check(target)
    print(reason)
    print(TRADING if trading else NOT_TRADING)
    return 0                                   # 恒为 0, 裁决看最后一行


if __name__ == "__main__":
    raise SystemExit(main())
