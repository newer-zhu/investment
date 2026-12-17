"""交易日历与 split / purge / embargo（CONTRACTS.md §2/§5）。

- 日历来源：``RAW_DATA/calendars/day.txt``（只读）。
- 正式样本：2016-08-09 ~ 2026-12-16。
- split：dev 2016-08-09~2022-12-31；valid 2023-01-01~2024-12-31；holdout 2025-01-01~2026-12-16。
- purge：训练样本决策日 d 的标签窗口 [d, d+purge_days] 不得触及测试窗口起点；
  即训练决策日最晚为 ``prev(start, purge_days + 1)``。
- embargo：测试窗口结束后再禁用 ``embargo_days`` 个交易日，之后才允许下一段训练；
  即允许起点为 ``next(end, embargo_days + 1)``。
"""
from __future__ import annotations

import bisect
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

from . import paths
from .config import load_config

FORMAL_START = "2016-08-09"
FORMAL_END = "2026-12-16"
DEFAULT_SPLITS: Dict[str, Tuple[str, str]] = {
    "dev": (FORMAL_START, "2022-12-31"),
    "valid": ("2023-01-01", "2024-12-31"),
    "holdout": ("2025-01-01", FORMAL_END),
}
DEFAULT_PURGE_DAYS = 20
DEFAULT_EMBARGO_DAYS = 5


class TradingCalendar:
    """基于 day.txt 的交易日历（日期为 ``YYYY-MM-DD`` 字符串）。"""

    def __init__(self, dates: Sequence[str]):
        cleaned = [str(d).strip() for d in dates if str(d).strip()]
        if not cleaned:
            raise ValueError("empty trading calendar")
        if any(cleaned[i] >= cleaned[i + 1] for i in range(len(cleaned) - 1)):
            raise ValueError("trading calendar must be strictly increasing")
        self.dates: List[str] = cleaned
        self._index: Dict[str, int] = {d: i for i, d in enumerate(cleaned)}

    # ---- 构造 ----
    @classmethod
    def load(cls, path: Optional[paths.Path] = None) -> "TradingCalendar":
        p = paths.QLIB_CALENDAR if path is None else path
        lines = [ln.strip() for ln in p.read_text(encoding="utf-8").splitlines()]
        return cls([ln for ln in lines if ln])

    # ---- 基础访问 ----
    def __len__(self) -> int:
        return len(self.dates)

    def __contains__(self, date: str) -> bool:
        return str(date) in self._index

    def index(self, date: str) -> int:
        """交易日 -> 全局下标；非交易日抛 KeyError。"""
        key = str(date)
        if key not in self._index:
            raise KeyError(f"{key} is not a trading day")
        return self._index[key]

    def position(self, date: str) -> int:
        """首个 >= date 的交易日下标（用于把任意日期对齐到日历，左闭）。"""
        return bisect.bisect_left(self.dates, str(date))

    # ---- prev / next ----
    def prev(self, date: str, n: int = 1) -> Optional[str]:
        """严格早于 date 的第 n 个交易日（date 可非交易日）；越界返回 None。"""
        if n < 1:
            raise ValueError("n must be >= 1")
        i = bisect.bisect_left(self.dates, str(date)) - 1
        j = i - (n - 1)
        return self.dates[j] if j >= 0 else None

    def next(self, date: str, n: int = 1) -> Optional[str]:
        """严格晚于 date 的第 n 个交易日（date 可非交易日）；越界返回 None。"""
        if n < 1:
            raise ValueError("n must be >= 1")
        i = bisect.bisect_right(self.dates, str(date))
        j = i + (n - 1)
        return self.dates[j] if j < len(self.dates) else None

    # ---- 区间 ----
    def slice(self, start: str, end: str) -> List[str]:
        """[start, end] 闭区间内的交易日列表。"""
        i0 = bisect.bisect_left(self.dates, str(start))
        i1 = bisect.bisect_right(self.dates, str(end))
        return self.dates[i0:i1]

    def range_indices(self, start: str, end: str) -> Tuple[int, int]:
        """[start, end] 闭区间对应的全局下标 (i0, i1)，为空抛 ValueError。"""
        i0 = bisect.bisect_left(self.dates, str(start))
        i1 = bisect.bisect_right(self.dates, str(end)) - 1
        if i1 < i0:
            raise ValueError(f"no trading day in [{start}, {end}]")
        return i0, i1


# ---- 模块级便捷函数（默认日历） ----
_DEFAULT_CAL: Optional[TradingCalendar] = None


def default_calendar() -> TradingCalendar:
    global _DEFAULT_CAL
    if _DEFAULT_CAL is None:
        _DEFAULT_CAL = TradingCalendar.load()
    return _DEFAULT_CAL


def prev_trading_day(date: str, n: int = 1) -> Optional[str]:
    return default_calendar().prev(date, n)


def next_trading_day(date: str, n: int = 1) -> Optional[str]:
    return default_calendar().next(date, n)


# ---- split / purge / embargo ----
@dataclass(frozen=True)
class SplitWindow:
    name: str
    start: str  # 窗口内首个交易日
    end: str  # 窗口内最后一个交易日
    start_idx: int  # 全局日历下标（闭）
    end_idx: int
    n_days: int
    purge_cutoff: Optional[str]  # 该窗口之前可用于训练的最后一个决策日
    embargo_start: Optional[str]  # 该窗口之后可用于训练的起始日（跳过 embargo）

    def as_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "start": self.start,
            "end": self.end,
            "start_idx": self.start_idx,
            "end_idx": self.end_idx,
            "n_days": self.n_days,
            "purge_cutoff": self.purge_cutoff,
            "embargo_start": self.embargo_start,
        }


def split_windows(
    calendar: Optional[TradingCalendar] = None,
    cfg: Optional[Dict[str, Any]] = None,
    purge_days: Optional[int] = None,
    embargo_days: Optional[int] = None,
) -> Dict[str, SplitWindow]:
    """按 CONTRACTS §2 切分 dev/valid/holdout，并给出 purge/embargo 边界。"""
    cal = calendar if calendar is not None else default_calendar()
    config = cfg if cfg is not None else load_config()
    p = int(config["backtest"]["purge_days"] if purge_days is None else purge_days)
    e = int(config["backtest"]["embargo_days"] if embargo_days is None else embargo_days)

    splits: Dict[str, Tuple[str, str]] = {
        "dev": (str(config["splits"]["dev"][0]), str(config["splits"]["dev"][1])),
        "valid": (str(config["splits"]["valid"][0]), str(config["splits"]["valid"][1])),
        "holdout": (str(config["splits"]["holdout"][0]), str(config["splits"]["holdout"][1])),
    }
    # base.yaml 里 backtest.holdout_start 可覆盖 holdout 起点
    holdout_start = config["backtest"].get("holdout_start")
    if holdout_start and str(holdout_start) != splits["holdout"][0]:
        splits["holdout"] = (str(holdout_start), splits["holdout"][1])

    out: Dict[str, SplitWindow] = {}
    for name in ("dev", "valid", "holdout"):
        start, end = splits[name]
        i0, i1 = cal.range_indices(start, end)
        d_start, d_end = cal.dates[i0], cal.dates[i1]
        out[name] = SplitWindow(
            name=name,
            start=d_start,
            end=d_end,
            start_idx=i0,
            end_idx=i1,
            n_days=i1 - i0 + 1,
            purge_cutoff=cal.prev(d_start, p + 1),
            embargo_start=cal.next(d_end, e + 1),
        )
    return out


def split_of(date: str, windows: Optional[Dict[str, SplitWindow]] = None) -> Optional[str]:
    """date 属于哪个 split；不属于任何窗口返回 None。"""
    wins = windows if windows is not None else split_windows()
    for name in ("dev", "valid", "holdout"):
        w = wins[name]
        if w.start <= str(date) <= w.end:
            return name
    return None


def allowed_train_dates(
    test_split: str,
    windows: Optional[Dict[str, SplitWindow]] = None,
    calendar: Optional[TradingCalendar] = None,
) -> Tuple[str, str]:
    """评估 ``test_split`` 时，训练段允许的决策日闭区间。

    - 以 dev 为测试：没有更早的训练段（抛 ValueError）。
    - 以 valid 为测试：训练段起点为 dev 起点，终点 = valid.purge_cutoff。
    - 以 holdout 为测试：训练段为 valid 起点..holdout.purge_cutoff（是否拼接 dev 由建模方决定）。
    """
    cal = calendar if calendar is not None else default_calendar()
    wins = windows if windows is not None else split_windows(cal)
    if test_split == "valid":
        train_start = wins["dev"].start
        cutoff = wins["valid"].purge_cutoff
    elif test_split == "holdout":
        train_start = wins["valid"].start
        cutoff = wins["holdout"].purge_cutoff
    else:
        raise ValueError(f"no earlier training window for split={test_split!r}")
    if cutoff is None or cutoff < train_start:
        raise ValueError(f"purge leaves no training data for split={test_split!r}")
    return train_start, cutoff
