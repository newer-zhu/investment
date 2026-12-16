"""更新实盘净值账本 data/positions/nav.csv。

用法:
    python -m qlib_project.scripts.update_nav              # 全量重建 + 合并写回
    python -m qlib_project.scripts.update_nav --backfill   # 同上, 显式表达"补历史"
    python -m qlib_project.scripts.update_nav --dry-run    # 只打印, 不落盘
    python -m qlib_project.scripts.update_nav --capital 40000
    python -m qlib_project.scripts.update_nav --start 2026-12-01 --end 2026-12-14

初始本金优先级: --capital > config.ini [strategy] nav_initial_capital > [strategy] max_funds。
两个配置都不写死一个新文件: 本金是你自己的账户事实, 不该由代码猜。

输出末尾一行 `=== NAV_SUMMARY === {json}` 供定时任务解析。
"""
import argparse
import json
import sys

import pandas as pd

from qlib_project.constants import CONFIG_PATH, TREND_NAV_FILE
from qlib_project.strategy import nav_ledger
from qlib_project.utils.util import load_config_from_ini


def _resolve_capital(cli_value):
    if cli_value is not None:
        return float(cli_value), "--capital"
    cfg = load_config_from_ini("strategy", path=str(CONFIG_PATH))
    for key in ("nav_initial_capital", "max_funds"):
        raw = cfg.get(key)
        if raw:
            try:
                return float(str(raw).strip()), f"config.ini[{key}]"
            except ValueError:
                continue
    return None, None


def main():
    ap = argparse.ArgumentParser(description="重建实盘净值账本")
    ap.add_argument("--capital", type=float, default=None,
                    help="初始本金(元); 省略则读 config.ini 的 nav_initial_capital / max_funds")
    ap.add_argument("--start", type=str, default=None, help="起始日 YYYY-MM-DD")
    ap.add_argument("--end", type=str, default=None, help="截止日 YYYY-MM-DD")
    ap.add_argument("--open-cost", type=float, default=0.0005, help="买入费率")
    ap.add_argument("--close-cost", type=float, default=0.001, help="卖出费率")
    ap.add_argument("--backfill", action="store_true", help="从最早成交日重建(默认行为)")
    ap.add_argument("--dry-run", action="store_true", help="只打印, 不写文件")
    args = ap.parse_args()

    capital, src = _resolve_capital(args.capital)
    if capital is None:
        print("✗ 找不到初始本金: 用 --capital 指定, 或在 config.ini "
              "[strategy] 里写 nav_initial_capital = 40000", file=sys.stderr)
        return 2

    import qlib
    qlib.config.C["kernels"] = 1
    qlib.config.C["joblib_backend"] = "threading"
    from qlib_project.strategy.trend_strategy import _ensure_qlib_init
    _ensure_qlib_init()

    # closed 只保留最近 300 条(sell_holding 的截断), 一旦触发, 最早的买入事件会从账本里
    # 消失, 净值就无法再从 initial_capital 全量重算 —— 提前把话说清楚, 别等曲线悄悄变形
    n_closed = len(nav_ledger._load_state().get("closed", []))
    if n_closed >= 290:
        print(f"⚠️ 已平仓 {n_closed} 条, 接近 300 条截断上限。截断后历史净值无法全量重算, "
              f"请先把 nav.csv 归档一份再继续。", file=sys.stderr)

    df = nav_ledger.rebuild(capital, start=args.start, end=args.end,
                            open_cost=args.open_cost, close_cost=args.close_cost)
    if df.empty:
        print("✗ 没有可重建的成交记录 (trend_positions.json 里 holdings/closed 都为空?)",
              file=sys.stderr)
        return 3

    neg = df[df["cash"] < 0]
    if not neg.empty:
        print(f"⚠️ {len(neg)} 个交易日现金为负(最低 {neg['cash'].min():.2f} 元): "
              f"初始本金 {capital:.0f} 偏小, 或漏记了某笔卖出。曲线仍会写出, 但先核对一下账本。",
              file=sys.stderr)

    if args.dry_run:
        print(df.tail(15).to_string(index=False))
    else:
        n = nav_ledger.write_nav(df, TREND_NAV_FILE, keep_old=True)
        print(f"✓ 已写入 {TREND_NAV_FILE} (共 {n} 行)")

    s = nav_ledger.summary(df, capital)
    print(f"\n本金 {s['initial']:.2f} 元 (来源: {src})")
    print(f"区间 {s['start']} ~ {s['end']}  ({s['days']} 个交易日)")
    print(f"期末净值 {s['nav']:.2f} 元  累计 {s['return']:+.2%}  最大回撤 {s['mdd']:.2%}  "
          f"已实现盈亏 {s['realized_pnl']:+.2f} 元")
    print(f"=== NAV_SUMMARY === {json.dumps(s, ensure_ascii=False)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
