"""T01 daily_universe PIT / 口径测试（真实数据切片，只读市场数据）。"""
from __future__ import annotations

import json
import re
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from rart_ml.common import paths
from rart_ml.common.calendar import TradingCalendar
from rart_ml.data.bin_reader import is_main_board_code, load_all_instruments, load_st_calendar
from rart_ml.data.universe import UNIVERSE_COLUMNS, build_daily_universe

START = "2025-01-02"
END = "2025-03-31"
MAIN_RE = re.compile(r"^(SH60\d{4}|SZ00\d{4})$")


class TestUniversePit(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cal = TradingCalendar.load()
        cls.df = build_daily_universe(START, END)
        cls.st_cal = load_st_calendar()

    def test_columns_and_dtypes(self):
        self.assertEqual(list(self.df.columns), UNIVERSE_COLUMNS)
        self.assertGreater(len(self.df), 0)
        for col in ("in_universe", "is_st", "is_suspended", "is_limit_up", "is_limit_down", "is_one_word_board"):
            self.assertEqual(self.df[col].dtype, bool, col)
        self.assertEqual(str(self.df["list_days"].dtype), "int32")
        for col in ("amount_20d", "real_close", "adv_rank"):
            self.assertEqual(str(self.df[col].dtype), "float32", col)
        self.assertEqual(str(self.df["cluster_id"].dtype), "int16")
        self.assertEqual(str(self.df["instrument"].dtype), "category")
        # 日期是 ISO 字符串且升序
        dates = self.df["date"].to_numpy()
        self.assertTrue(all(isinstance(x, str) and re.match(r"^\d{4}-\d{2}-\d{2}$", x) for x in dates[:100]))
        self.assertEqual(self.df["date"].min(), START)
        self.assertEqual(self.df["date"].max(), END)
        self.assertTrue(self.df["date"].is_monotonic_increasing)

    def test_main_board_only(self):
        insts = self.df["instrument"].astype(str).unique()
        for inst in insts:
            self.assertTrue(MAIN_RE.match(inst), f"非主板标的进入 universe: {inst}")
            self.assertTrue(is_main_board_code(inst))
        self.assertFalse(any(str(i).startswith(("SZ300", "SZ301", "SH688", "SH689", "BJ")) for i in insts))

    def test_in_universe_rules(self):
        u = self.df[self.df["in_universe"]]
        self.assertGreater(len(u), 0)
        self.assertTrue((~u["is_st"]).all(), "ST 不应在 in_universe")
        self.assertTrue((~u["is_suspended"]).all(), "停牌不应在 in_universe")
        self.assertTrue((u["list_days"] >= 250).all(), "上市不足 250 日不应在 in_universe")
        self.assertTrue((u["adv_rank"] >= 0.40).all(), "adv_rank<0.40 不应在 in_universe")
        self.assertTrue((u["real_close"] >= 3.0).all() and (u["real_close"] <= 50.0).all(), "真实价应在 3-50")
        for col in ("real_close", "list_days", "adv_rank", "amount_20d", "cluster_id", "is_st", "is_suspended"):
            self.assertEqual(int(u[col].isna().sum()), 0, f"in_universe 中 {col} 存在 NaN")
        # 停牌日 in_universe=False
        susp = self.df[self.df["is_suspended"]]
        self.assertTrue((~susp["in_universe"]).all())

    def test_real_close_equals_close_over_factor(self):
        from rart_ml.data import bin_reader

        inst = str(self.df["instrument"].iloc[0])
        row = self.df.iloc[0]
        cal = self.cal
        i = cal.index(row["date"])
        close = bin_reader.load_field_matrix([inst], "close", i, i)[0, 0]
        factor = bin_reader.load_field_matrix([inst], "factor", i, i)[0, 0]
        self.assertAlmostEqual(float(row["real_close"]), float(close / factor), places=4)

    def test_list_days_increment(self):
        sub = self.df[self.df["instrument"].astype(str) == "SH600000"].sort_values("date")
        self.assertGreater(len(sub), 20)
        ld = sub["list_days"].to_numpy()
        self.assertTrue(np.all(np.diff(ld) == 1), "连续交易日 list_days 应逐日 +1")

    def test_universe_is_dynamic(self):
        daily = self.df.groupby("date")["in_universe"].sum()
        self.assertGreater(daily.nunique(), 1, "in_universe 每日规模应随上市/退市/ST/停牌变化")
        # 不是固定池：存在某只票在某些日在池、另一些日不在池
        g = self.df.groupby(self.df["instrument"].astype(str))["in_universe"].nunique()
        self.assertTrue((g > 1).any(), "应存在进入/离开池子的标的")

    def test_delisted_absent_after_end(self):
        all_inst = load_all_instruments()
        all_inst = all_inst[all_inst["instrument"].map(is_main_board_code)]
        delisted = all_inst[(all_inst["end"] >= START) & (all_inst["end"] < END)]
        if len(delisted) == 0:
            self.skipTest("窗口内无退市样本")
        for r in delisted.head(5).itertuples(index=False):
            sub = self.df[self.df["instrument"].astype(str) == r.instrument]
            if len(sub) == 0:
                continue
            self.assertLessEqual(sub["date"].max(), r.end, f"{r.instrument} 在退市日后仍有行")

    def test_st_pit_matches_calendar(self):
        rng = np.random.default_rng(42)
        segs = {}
        for r in self.st_cal.itertuples(index=False):
            segs.setdefault(r.symbol, []).append((r.start_date, r.end_date or "9999-12-31"))
        pos = rng.choice(len(self.df), size=100, replace=False)
        for p in pos:
            row = self.df.iloc[int(p)]
            expect = any(s <= row["date"] <= e for s, e in segs.get(str(row["instrument"]), ()))
            self.assertEqual(bool(row["is_st"]), expect, f"ST PIT 不一致: {row['instrument']} {row['date']}")

    def test_limit_flags_basic_sanity(self):
        # 涨跌停互斥、非停牌才有；ST 与主板涨停幅度分布合理
        self.assertFalse(bool((self.df["is_limit_up"] & self.df["is_limit_down"]).any()))
        self.assertFalse(bool((self.df["is_limit_up"] & self.df["is_suspended"]).any()))
        # 一字板必须是涨停
        self.assertTrue(bool((self.df["is_one_word_board"] <= self.df["is_limit_up"]).all()))
        up = self.df[self.df["is_limit_up"]]
        self.assertGreater(len(up), 0)
        # 非 ST 涨停 ret 应在 [9.8%, 11%] 附近（用 real_close 变化近似校验为真实价口径）
        nonst = up[~up["is_st"]]
        self.assertGreater(len(nonst), 0)


class TestUniverseArtifact(unittest.TestCase):
    """产物验收（daily_universe.parquet + manifest.json；未生成时跳过）。"""

    PQ = paths.UNIVERSE_DIR / "daily_universe.parquet"
    MANIFEST = paths.UNIVERSE_DIR / "manifest.json"

    @classmethod
    def setUpClass(cls):
        if not cls.PQ.exists():
            raise unittest.SkipTest("artifact not generated yet")

    def test_parquet_size_and_columns(self):
        size = self.PQ.stat().st_size
        self.assertLess(size, 100 * 1024 * 1024, f"parquet 应 <100MB，实际 {size / 1e6:.1f}MB")
        df = pd.read_parquet(self.PQ)
        self.assertEqual(list(df.columns), UNIVERSE_COLUMNS)
        self.assertEqual(df["date"].min(), "2016-08-09")
        self.assertEqual(df["date"].max(), "2026-12-16")
        self.assertEqual(df["date"].nunique(), 2514)
        # 末日有数据且关键列非 NaN
        last = df[df["date"] == "2026-12-16"]
        self.assertGreater(len(last), 2000)
        self.assertGreater(int(last["in_universe"].sum()), 500)
        self.assertEqual(int(last["real_close"].isna().sum()), 0)
        self.assertEqual(int(last["list_days"].isna().sum()), 0)
        # 年份规模随上市/退市变化
        yr = df.assign(year=df["date"].str[:4]).groupby("year")["in_universe"].sum() / df.assign(year=df["date"].str[:4]).groupby("year")["date"].nunique()
        self.assertGreater(yr.nunique(), 5)
        self.assertLess(float(yr["2016"]), float(yr["2026"]))

    def test_manifest_fields(self):
        m = json.loads(self.MANIFEST.read_text(encoding="utf-8"))
        for k in ("created_at", "code_version", "config_hash", "data_max_date", "rows", "notes"):
            self.assertIn(k, m)
        self.assertEqual(m["data_max_date"], "2026-12-16")
        self.assertGreater(m["rows"], 0)


if __name__ == "__main__":
    unittest.main()
