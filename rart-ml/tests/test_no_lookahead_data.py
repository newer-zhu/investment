"""T01 无前视 / 截断不变性 / split-purge-embargo 测试。"""
from __future__ import annotations

import re
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from rart_ml.common import paths
from rart_ml.common.calendar import (
    FORMAL_END,
    FORMAL_START,
    TradingCalendar,
    allowed_train_dates,
    next_trading_day,
    prev_trading_day,
    split_of,
    split_windows,
)
from rart_ml.data.universe import build_daily_universe

SRC_DIRS = [paths.SRC_ROOT / "rart_ml" / "data", paths.SRC_ROOT / "rart_ml" / "common"]


class TestNoLookahead(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cal = TradingCalendar.load()
        cls.df_short = build_daily_universe("2025-01-02", "2025-02-28")
        cls.df_long = build_daily_universe("2025-01-02", "2025-03-31")
        cls.df_last = build_daily_universe("2026-10-01", "2026-12-16")

    def test_truncation_invariance(self):
        """截断到 T 的构建结果 == 全量构建截断到 T（无前视：滚动/分位/标志都不依赖未来）。"""
        full_cut = self.df_long[self.df_long["date"] <= "2025-02-28"].reset_index(drop=True)
        short = self.df_short.reset_index(drop=True)
        self.assertEqual(len(short), len(full_cut))
        # 类别集合可能因更长窗口新上市标的而不同，先转成字符串再逐值比较
        a = short.assign(instrument=short["instrument"].astype(str))
        b = full_cut.assign(instrument=full_cut["instrument"].astype(str))
        pd.testing.assert_frame_equal(a, b, check_exact=True)

    def test_last_day_has_data_and_no_nan(self):
        df = self.df_last
        self.assertEqual(df["date"].max(), "2026-12-16")
        last = df[df["date"] == "2026-12-16"]
        self.assertGreater(len(last), 2000, "末日应有 2000+ 在场标的")
        self.assertGreater(int(last["in_universe"].sum()), 500)
        for col in ("real_close", "list_days", "is_st", "is_suspended", "in_universe", "cluster_id"):
            self.assertEqual(int(last[col].isna().sum()), 0, f"末日 {col} 存在 NaN")
        uni = last[last["in_universe"]]
        for col in ("real_close", "amount_20d", "adv_rank", "list_days"):
            self.assertEqual(int(uni[col].isna().sum()), 0, f"末日 in_universe {col} 存在 NaN")
        # 最后一日 adv_rank 已由预热段保证（非前 20 日空值）
        self.assertGreater(float(last["adv_rank"].notna().mean()), 0.8)

    def test_calendar_prev_next(self):
        cal = self.cal
        self.assertEqual(cal.dates[0], "2000-01-04")
        self.assertEqual(cal.dates[-1], FORMAL_END)
        self.assertEqual(prev_trading_day("2026-12-16"), "2026-12-15")
        self.assertEqual(next_trading_day("2026-12-15"), "2026-12-16")
        self.assertEqual(next_trading_day("2026-12-16"), None)
        self.assertEqual(prev_trading_day("2000-01-04"), None)
        # 非交易日对齐（周日 → 前一交易日周五 / 后一交易日周一）
        self.assertEqual(prev_trading_day("2026-12-13"), "2026-12-11")
        self.assertEqual(next_trading_day("2026-12-13"), "2026-12-14")
        with self.assertRaises(KeyError):
            cal.index("2026-12-19")

    def test_split_windows_and_purge_embargo(self):
        wins = split_windows(self.cal)
        self.assertEqual(wins["dev"].start, FORMAL_START)
        self.assertEqual(wins["holdout"].end, FORMAL_END)
        self.assertLess(wins["dev"].end, wins["valid"].start)
        self.assertLess(wins["valid"].end, wins["holdout"].start)
        # 三个窗口交易日数之和 = 正式样本全部交易日
        total = len(self.cal.slice(FORMAL_START, FORMAL_END))
        self.assertEqual(wins["dev"].n_days + wins["valid"].n_days + wins["holdout"].n_days, total)
        # purge：训练决策日 d 的标签窗口 [d, d+20] 不触及测试起点
        for name in ("valid", "holdout"):
            w = wins[name]
            self.assertEqual(w.purge_cutoff, self.cal.prev(w.start, 21))
            self.assertLess(self.cal.next(w.purge_cutoff, 20), w.start)
            # embargo：测试结束后再禁用 5 个交易日
            self.assertEqual(w.embargo_start, self.cal.next(w.end, 6))
        # allowed_train_dates
        s, e = allowed_train_dates("valid", wins, self.cal)
        self.assertEqual((s, e), (wins["dev"].start, wins["valid"].purge_cutoff))
        with self.assertRaises(ValueError):
            allowed_train_dates("dev", wins, self.cal)

    def test_split_of(self):
        wins = split_windows(self.cal)
        self.assertEqual(split_of("2016-08-09", wins), "dev")
        self.assertEqual(split_of("2022-12-30", wins), "dev")
        self.assertIsNone(split_of("2022-12-31", wins))  # 周六，不属于任何窗口
        self.assertEqual(split_of("2023-01-03", wins), "valid")
        self.assertEqual(split_of("2025-01-02", wins), "holdout")
        self.assertEqual(split_of("2026-12-16", wins), "holdout")
        self.assertIsNone(split_of("2010-01-04", wins))

    def test_no_negative_shift_in_data_common(self):
        """lint：data/common 源码不得出现负向 shift / 负向 Ref（前视特征写法）。"""
        patterns = [re.compile(r"shift\(\s*-"), re.compile(r"Ref\([^)]*,\s*-")]
        offenders = []
        for d in SRC_DIRS:
            for p in sorted(Path(d).rglob("*.py")):
                text = p.read_text(encoding="utf-8")
                # 去掉注释行再查
                body = "\n".join(ln for ln in text.splitlines() if not ln.strip().startswith("#"))
                for pat in patterns:
                    if pat.search(body):
                        offenders.append((str(p), pat.pattern))
        self.assertEqual(offenders, [], f"发现负向 shift/Ref: {offenders}")

    def test_no_future_labels_in_universe_columns(self):
        from rart_ml.data.universe import UNIVERSE_COLUMNS

        forbidden = {"label", "ret_fwd", "future", "y", "target"}
        for c in UNIVERSE_COLUMNS:
            self.assertNotIn(c.lower(), forbidden)
        self.assertNotIn("ret_adj", UNIVERSE_COLUMNS)  # 涨跌停中间量不落盘
        self.assertNotIn("ret_real", UNIVERSE_COLUMNS)


if __name__ == "__main__":
    unittest.main()
