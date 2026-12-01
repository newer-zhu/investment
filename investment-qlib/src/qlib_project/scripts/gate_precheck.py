"""大盘闸门预检 —— 给"要不要拉全量数据"这个决策用。

为什么需要它:
    完整的数据更新分两段: dolt pull(约 1 分钟) + 转 qlib bin(约 9 分钟)。
    闸门关着的时候没必要做第二段, 所以先只 pull、只查指数, 判完闸门再说。

判定口径 (与 utils.market_gate 完全一致, 不许另写一份):
    1. 历史状态: 用本地 qlib 数据(完整历史)回放状态机, 得到"本地数据末日"那天的状态。
    2. 续算: dolt 里比本地新的指数收盘(通常就是今天), 用同一状态机往后推进。
    3. MA20 只用 dolt 自己的收盘算 —— qlib 的 $close 是复权口径(SH000300 被整体缩放了
       1.0175 倍), 两边不能混; 但 close/MA20 是尺度无关的比值, 所以状态机可以无缝接续。

退出码: 0=开闸 10=关闸 20=无法判定
stdout 最后一行: GATE_OPEN / GATE_CLOSED / GATE_UNKNOWN
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from qlib_project.constants import DATA_PATH, TREND_RULES
from qlib_project.utils.market_gate import INDEX_CODE, compute_gate, gate_series

CONTAINER = "quirky_joliot"
DOLT_DIR = "/dolt/investment_data"
FETCH_ROWS = 60          # 多取一些: 本地数据落后 N 个交易日时仍要凑够 20 日均线


def _docker(script: str, timeout: int) -> tuple[int, str]:
    """在容器里跑一段 bash, 返回 (退出码, 输出)。"""
    try:
        p = subprocess.run(
            ["docker", "exec", CONTAINER, "bash", "-c", script],
            capture_output=True, text=True, timeout=timeout,
        )
        return p.returncode, (p.stdout or "") + (p.stderr or "")
    except subprocess.TimeoutExpired:
        return 124, f"⏱ docker exec 超时({timeout}s)"
    except FileNotFoundError:
        return 127, "docker 命令不存在"
    except Exception as exc:                     # noqa: BLE001 - 预检绝不能让流水线崩
        return 1, f"docker exec 异常: {exc}"


def dolt_pull(timeout: int = 900) -> tuple[bool, str]:
    """只做 pull, 不转 bin。沿用容器脚本同一套"清工作区"步骤, 否则会卡在 pull。"""
    script = (
        f"cd {DOLT_DIR} && "
        "dolt checkout master 2>/dev/null || true; "
        "dolt table rm ts_st_info 2>/dev/null || true; "
        "timeout 600 dolt fetch origin master || exit 91; "
        "dolt reset origin/master >/dev/null 2>&1 || true; "
        "dolt checkout . >/dev/null 2>&1 || true; "
        "dolt status | awk '/deleted:|modified:/{print $2}' | while read -r t; do "
        '[ -n "$t" ] && dolt checkout "$t" >/dev/null 2>&1 || true; done; '
        "dolt pull origin master"
    )
    rc, out = _docker(script, timeout)
    tail = " | ".join(l for l in out.strip().splitlines()[-2:])
    return rc == 0, f"rc={rc} {tail[:200]}"


def dolt_index_closes(n: int = FETCH_ROWS) -> pd.Series:
    """从 dolt 读指数最近 n 个收盘 (date -> close), 升序。查不到返回空 Series。"""
    sql = (f"select tradedate, close from final_a_stock_eod_price "
           f"where symbol='{INDEX_CODE}' order by tradedate desc limit {n}")
    rc, out = _docker(f"cd {DOLT_DIR} && dolt sql -q \"{sql}\" -r csv", 300)
    if rc != 0 or not out.strip():
        return pd.Series(dtype=float)
    rows = []
    for line in out.strip().splitlines():
        parts = line.split(",")
        if len(parts) < 2 or parts[0].lower().startswith("tradedate"):
            continue
        try:
            rows.append((pd.Timestamp(parts[0].strip()), float(parts[1])))
        except ValueError:
            continue
    if not rows:
        return pd.Series(dtype=float)
    s = pd.Series({d: c for d, c in rows}).sort_index()
    return s[~s.index.duplicated(keep="last")]


def local_gate_state():
    """本地 qlib 数据回放出的闸门状态。返回 (state, last_date, close, ma20)。"""
    import qlib
    from qlib.data import D

    qlib.init(provider_uri=str(DATA_PATH), region="cn", kernels=1)
    cal = D.calendar()
    if len(cal) == 0:
        return None
    last = pd.Timestamp(cal[-1])
    b = float(TREND_RULES["market_gate_buffer"])
    c = int(TREND_RULES["market_gate_confirm"])
    ser = gate_series(str((last - pd.Timedelta(days=400)).date()), str(last.date()),
                      buffer=b, confirm=c)
    if ser.empty:
        return None
    return bool(ser["ok"].iloc[-1]), last, float(ser["close"].iloc[-1]), float(ser["ma20"].iloc[-1])


def continue_state(seed: bool, closes: pd.Series, after: pd.Timestamp,
                   buffer: float) -> list[tuple[pd.Timestamp, float, float, float, bool]]:
    """把状态机从 after 之后逐日推进 (seed = after 那天的状态)。

    返回 [(date, close, ma20, dev, state), ...], 只含 after 之后的交易日。
    MA20 一律用传入的 closes 自己算: 两侧复权尺度不同(qlib 的 SH000300 被整体缩放),
    混用会让均线错位; 但 close/MA20 是尺度无关的比值, 状态机可以接着走。
    """
    ma20_all = closes.rolling(20).mean()
    newer = closes[closes.index > after]
    out = []
    cur = seed
    for ts in newer.index:
        cl, ma = float(closes.loc[ts]), float(ma20_all.loc[ts])
        if not (np.isfinite(cl) and np.isfinite(ma)) or ma <= 0:
            continue
        if cur and cl < ma * (1 - buffer):
            cur = False
        elif not cur and cl > ma * (1 + buffer):
            cur = True
        out.append((ts, cl, ma, cl / ma - 1, cur))
    return out


def main() -> int:
    b = float(TREND_RULES["market_gate_buffer"])
    c = int(TREND_RULES["market_gate_confirm"])

    ok, msg = dolt_pull()
    print(f"📥 dolt pull: {'成功' if ok else '失败'}  {msg}")
    if not ok:
        print("GATE_UNKNOWN")
        return 20

    closes = dolt_index_closes()
    if closes.empty:
        print("❌ 读不到指数收盘 (dolt sql 失败)")
        print("GATE_UNKNOWN")
        return 20

    dolt_last = closes.index[-1]
    print(f"📅 dolt 指数末日: {dolt_last.date()}  收盘 {closes.iloc[-1]:.2f}")

    state = local_gate_state()
    if state is None:
        # 本地完全没有数据(极端情况): 只能用 dolt 自己做 warmup, 状态从"开"起步
        print("⚠️ 本地无 qlib 数据, 仅用 dolt 序列回放 (状态初值按开闸)")
        ma20 = closes.rolling(20).mean()
        gate = compute_gate(closes, ma20, buffer=b, confirm=c)
        dev = float(closes.iloc[-1] / ma20.iloc[-1] - 1)
        verdict = bool(gate.iloc[-1])
        print(f"   收盘 {closes.iloc[-1]:.2f}  MA20 {ma20.iloc[-1]:.2f}  偏离 {dev:+.2%}")
        print("GATE_OPEN" if verdict else "GATE_CLOSED")
        return 0 if verdict else 10

    loc_state, loc_last, loc_close, loc_ma20 = state
    print(f"📅 本地数据末日: {loc_last.date()}  "
          f"收盘 {loc_close:.2f}  MA20 {loc_ma20:.2f}  状态 {'开' if loc_state else '关'}")

    newer = closes[closes.index > loc_last]
    if newer.empty:
        # 本地已是最新: 直接用本地回放结果, 数值用 qlib 口径打印
        dev = loc_close / loc_ma20 - 1
        print(f"   本地已覆盖到最新交易日, 无续算")
        print(f"   偏离 MA20 {dev:+.2%}  开闸线 {loc_ma20 * (1 + b):.4f}  "
              f"关闸线 {loc_ma20 * (1 - b):.4f}")
        print("GATE_OPEN" if loc_state else "GATE_CLOSED")
        return 0 if loc_state else 10

    print(f"🔗 续算 {len(newer)} 个交易日 (本地数据落后)")
    steps = continue_state(loc_state, closes, loc_last, b)
    if not steps:
        print("❌ 续算无有效数据 (指数收盘/均线缺失), 按无法判定处理")
        print("GATE_UNKNOWN")
        return 20
    for ts, cl, ma, dev, st in steps:
        print(f"   {ts.date()}: 收盘 {cl:.2f}  MA20 {ma:.2f}  偏离 {dev:+.2%}  "
              f"→ {'开' if st else '关'}")
    last_ts, last_close, last_ma20, last_dev, cur = steps[-1]
    print(f"   开闸线 {last_ma20 * (1 + b):.4f}  /  关闸线 {last_ma20 * (1 - b):.4f}")
    print("GATE_OPEN" if cur else "GATE_CLOSED")
    return 0 if cur else 10


if __name__ == "__main__":
    sys.exit(main())
