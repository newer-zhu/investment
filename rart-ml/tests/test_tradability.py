"""T01 可交易性口径单元测试（合成数据，不依赖真实行情）。"""
from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from rart_ml.common.config import load_config
from rart_ml.data.tradability import (
    MarketData,
    compute_tradability,
    compute_tradability_matrices,
    limit_pct_matrix,
)

CFG = load_config()


def _make_market():
    """构造 25 个交易日 × 7 只股票的合成矩阵（覆盖 ST 制度切换/除权/停牌/新股/价格带）。"""
    dates = [d.strftime("%Y-%m-%d") for d in pd.bdate_range("2026-06-25", periods=25)]
    # 0:06-25 1:06-26 2:06-29 3:06-30 4:07-01 5:07-02 6:07-03 7:07-06 8:07-07 ...
    instruments = ["SH600001", "SH600002", "SH600003", "SH600004", "SZ000001", "SZ000002", "SZ000003"]
    t_len, n_len = len(dates), len(instruments)

    close = np.full((t_len, n_len), 10.0, dtype=np.float32)
    factor = np.ones((t_len, n_len), dtype=np.float32)
    volume = np.full((t_len, n_len), 1000.0, dtype=np.float32)
    amounts = np.array([5000.0, 1000.0, 1500.0, 2000.0, 3000.0, 2500.0, 500.0], dtype=np.float32)
    amount = np.tile(amounts, (t_len, 1)).astype(np.float32)

    # --- SH600001：正常股；07-03 一字涨停(+10%)，07-06 跌停(-10%)，之后横盘 9.95 ---
    close[5, 0] = 10.0
    close[6, 0] = 11.0  # +10%
    close[7, 0] = 9.9  # -10%
    close[8:, 0] = 9.95

    # --- SH600002：ST；07-01 +10%（超 5% 上界→不标），07-02 +5%，07-03 +5%，07-06 +10%，07-07 +10% ---
    close[:4, 1] = 5.0
    close[4, 1] = 5.5  # +10% 超限
    close[5, 1] = 5.775  # +5%
    close[6, 1] = 6.06375  # +5%
    close[7, 1] = 6.670125  # +10%（2026-07-06 起 ST 10%）
    close[8, 1] = 7.3371375  # +10%
    close[9:, 1] = 7.3371375

    # --- SH600003：新股，list_start_idx=10（07-09 上市）；07-10 +30%（前 5 日不设限），07-16 +10% ---
    close[:, 2] = np.nan
    close[10, 2] = 13.0
    close[11, 2] = 16.9  # +30%
    close[12:15, 2] = 16.9
    close[15, 2] = 18.59  # +10%，list_days=6
    close[16:, 2] = 18.59

    # --- SH600004：07-01 停牌（NaN），07-02 复牌 +10%（参考价=最后有效收盘 10.0）---
    close[4, 3] = np.nan
    volume[4, 3] = np.nan
    close[5, 3] = 11.0
    close[6:, 3] = 11.0

    # --- SZ000001：07-01 起 factor 1.0→1.1（除权），复权价 10 连续 → ret_adj=0，ret_real≈-9.09% ---
    factor[4:, 4] = 1.1

    # --- SZ000002：价格 60 元（超 50 上限）；SZ000003：价格 2.5 元（低于 3 下限）---
    close[:, 5] = 60.0
    close[:, 6] = 2.5

    open_ = close.copy()
    high = close.copy()
    low = close.copy()
    # SH600001 07-03 一字：OHLC 全等 11.0；07-06 非一字（开 10.5 高 11 低 9.9）
    open_[7, 0], high[7, 0], low[7, 0] = 10.5, 11.0, 9.9
    # 停牌日 OHLC 全 NaN
    open_[4, 3] = high[4, 3] = low[4, 3] = np.nan
    # 新股上市前全 NaN
    open_[:10, 2] = high[:10, 2] = low[:10, 2] = np.nan

    list_start_idx = np.array([-300, -300, 10, -300, -300, -300, -300], dtype=np.int64)
    end_idx = np.full(n_len, t_len - 1, dtype=np.int64)
    date_gidx = np.arange(t_len, dtype=np.int64)
    alive = (date_gidx[:, None] >= list_start_idx[None, :]) & (date_gidx[:, None] <= end_idx[None, :])

    is_st = np.zeros((t_len, n_len), dtype=bool)
    is_st[:, 1] = True

    md = MarketData(
        dates=dates,
        instruments=instruments,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
        amount=amount,
        factor=factor,
        alive=alive,
        is_st=is_st,
        date_global_idx=date_gidx,
        list_start_idx=list_start_idx,
    )
    return md, compute_tradability_matrices(md, CFG)


class TestTradability(unittest.TestCase):
    def setUp(self):
        self.md, self.res = _make_market()
        self.dates = list(self.md.dates)

    def idx(self, date: str) -> int:
        return self.dates.index(date)

    def test_real_close_and_ret_adj_formula(self):
        r = self.res
        i = self.idx("2026-07-01")
        # 除权日：真实价 = 10/1.1；ret_adj=0（复权价连续），ret_real ≈ -9.09%
        self.assertAlmostEqual(float(r.real_close[i, 4]), 10.0 / 1.1, places=4)
        self.assertAlmostEqual(float(r.ret_adj[i, 4]), 0.0, places=5)
        self.assertAlmostEqual(float(r.ret_real[i, 4]), (1.0 / 1.1) - 1.0, places=4)
        # 除权日不触发涨跌停
        self.assertFalse(bool(r.is_limit_down[i, 4]))
        self.assertFalse(bool(r.is_limit_up[i, 4]))

    def test_limit_up_one_word_and_limit_down(self):
        r = self.res
        i_up = self.idx("2026-07-03")
        self.assertTrue(bool(r.is_limit_up[i_up, 0]))
        self.assertTrue(bool(r.is_one_word_board[i_up, 0]))
        self.assertAlmostEqual(float(r.ret_adj[i_up, 0]), 0.10, places=4)
        i_dn = self.idx("2026-07-06")
        self.assertTrue(bool(r.is_limit_down[i_dn, 0]))
        self.assertFalse(bool(r.is_one_word_board[i_dn, 0]))  # 非一字（OHLC 不全等）
        self.assertFalse(bool(r.is_limit_up[i_dn, 0]))

    def test_st_limit_regime_switch(self):
        r = self.res
        # 2026-07-01 ST +10%：超过 5%+1% 上界 → 不标（无涨跌幅限制情形）
        i0 = self.idx("2026-07-01")
        self.assertFalse(bool(r.is_limit_up[i0, 1]))
        # 2026-07-02 / 07-03 ST +5% → 涨停
        self.assertTrue(bool(r.is_limit_up[self.idx("2026-07-02"), 1]))
        self.assertTrue(bool(r.is_limit_up[self.idx("2026-07-03"), 1]))
        # 2026-07-06 起 ST 10% → 涨停
        self.assertTrue(bool(r.is_limit_up[self.idx("2026-07-06"), 1]))
        self.assertTrue(bool(r.is_limit_up[self.idx("2026-07-07"), 1]))
        # limit_pct_matrix 切换日
        pct = limit_pct_matrix(self.md.is_st, self.dates, CFG)
        self.assertAlmostEqual(float(pct[self.idx("2026-07-03"), 1]), 0.05, places=6)
        self.assertAlmostEqual(float(pct[self.idx("2026-07-06"), 1]), 0.10, places=6)
        self.assertAlmostEqual(float(pct[self.idx("2026-07-06"), 0]), 0.10, places=6)

    def test_new_listing_no_limit_first_5_days(self):
        r = self.res
        # 上市首日 list_days=1，无前收 → 不标
        self.assertEqual(int(r.list_days[self.idx("2026-07-09"), 2]), 1)
        self.assertFalse(bool(r.is_limit_up[self.idx("2026-07-09"), 2]))
        # 第 2 日 +30%：list_days=2 ≤5 → 不标
        self.assertEqual(int(r.list_days[self.idx("2026-07-10"), 2]), 2)
        self.assertFalse(bool(r.is_limit_up[self.idx("2026-07-10"), 2]))
        # 第 6 日 +10%：list_days=6 → 标涨停
        self.assertEqual(int(r.list_days[self.idx("2026-07-16"), 2]), 6)
        self.assertTrue(bool(r.is_limit_up[self.idx("2026-07-16"), 2]))

    def test_suspension_and_resumption(self):
        r = self.res
        i_susp = self.idx("2026-07-01")
        self.assertTrue(bool(r.is_suspended[i_susp, 3]))
        self.assertFalse(bool(r.in_universe[i_susp, 3]))
        self.assertFalse(bool(r.is_limit_up[i_susp, 3]))
        # 复牌日参考价 = 停牌前最后有效收盘 10.0 → +10% 涨停
        i_res = self.idx("2026-07-02")
        self.assertFalse(bool(r.is_suspended[i_res, 3]))
        self.assertAlmostEqual(float(r.ret_adj[i_res, 3]), 0.10, places=4)
        self.assertTrue(bool(r.is_limit_up[i_res, 3]))

    def test_universe_filters(self):
        r = self.res
        i = self.idx("2026-07-20")
        # SH600001：非ST、上市>=250、非停牌、价格 3-50、adv_rank 最高 → 合格
        self.assertTrue(bool(r.in_universe[i, 0]))
        self.assertAlmostEqual(float(r.adv_rank[i, 0]), 1.0, places=5)
        self.assertAlmostEqual(float(r.amount_20d[i, 0]), 5000.0, places=1)
        # ST 永不在池
        self.assertFalse(bool(r.in_universe[i, 1]))
        # 新股 list_days<250 不在池
        self.assertLess(int(r.list_days[i, 2]), 250)
        self.assertFalse(bool(r.in_universe[i, 2]))
        # 价格 >50 / <3 不在池
        self.assertGreater(float(r.real_close[i, 5]), 50.0)
        self.assertFalse(bool(r.in_universe[i, 5]))
        self.assertLess(float(r.real_close[i, 6]), 3.0)
        self.assertFalse(bool(r.in_universe[i, 6]))
        # SZ000001：除权后 real_close=9.09、adv_rank=6/7>=0.4 → 合格
        self.assertTrue(bool(r.in_universe[i, 4]))
        self.assertGreaterEqual(float(r.adv_rank[i, 4]), 0.40)

    def test_adv_rank_and_amount_20d(self):
        r = self.res
        i = self.idx("2026-07-20")
        # 停牌日（07-01）不影响之后 20 日窗口的均额（该窗口 15 个有效值以上）
        vals = r.amount_20d[i]
        finite = vals[np.isfinite(vals)]
        self.assertGreater(len(finite), 0)
        self.assertTrue(np.all((finite >= 500.0) & (finite <= 5000.0)))
        # 截面分位单调：amount 越大 adv_rank 越大
        self.assertGreater(float(r.adv_rank[i, 0]), float(r.adv_rank[i, 4]))
        self.assertGreater(float(r.adv_rank[i, 4]), float(r.adv_rank[i, 1]))
        # 上市初期（前 15 个有效成交日）均额为 NaN
        self.assertTrue(np.isnan(r.amount_20d[self.idx("2026-07-16"), 2]))

    def test_amount_20d_uses_real_turnover(self):
        """流动性必须用真实成交额 amount/factor（复权口径不能跨标的直接排序）。"""
        md, r = self.md, self.res
        i = self.idx("2026-07-20")
        # SZ000001：07-01 起 factor=1.1，窗口 0..17 的均额应为 mean(amount/factor)，而不是 mean(amount)=3000
        expected = float(np.mean(md.amount[: i + 1, 4] / md.factor[: i + 1, 4]))
        self.assertAlmostEqual(float(r.amount_20d[i, 4]), expected, places=2)
        self.assertNotAlmostEqual(float(r.amount_20d[i, 4]), 3000.0, places=1)
        # factor=1 的标的保持不变
        self.assertAlmostEqual(float(r.amount_20d[i, 0]), 5000.0, places=1)

    def test_config_override_not_swallowed(self):
        """传入完整 cfg 的 universe 覆盖必须生效（limit_pct_matrix 不能再回退默认值）。"""
        from copy import deepcopy

        from rart_ml.common.config import DEFAULT_CONFIG

        md = self.md
        cfg2 = deepcopy(DEFAULT_CONFIG)
        cfg2["universe"]["st_limit_pct_before"] = 0.03
        cfg2["universe"]["st_limit_pct_after"] = 0.20
        pct2 = limit_pct_matrix(md.is_st, self.dates, cfg2)
        self.assertAlmostEqual(float(pct2[self.idx("2026-07-03"), 1]), 0.03, places=6)
        self.assertAlmostEqual(float(pct2[self.idx("2026-07-06"), 1]), 0.20, places=6)
        res2 = compute_tradability_matrices(md, cfg2)
        # ST 07-02 +5%：3% 限制带 [2.8%,4%] → 不标；默认 5% 口径下会标
        self.assertFalse(bool(res2.is_limit_up[self.idx("2026-07-02"), 1]))
        self.assertTrue(bool(self.res.is_limit_up[self.idx("2026-07-02"), 1]))
        # ST 07-06 +10%：20% 限制带 → 不标；默认 10% 口径下会标
        self.assertFalse(bool(res2.is_limit_up[self.idx("2026-07-06"), 1]))
        self.assertTrue(bool(self.res.is_limit_up[self.idx("2026-07-06"), 1]))
        # 非 ST 主板 10% 不受 ST 覆盖影响
        self.assertTrue(bool(res2.is_limit_up[self.idx("2026-07-03"), 0]))

    def test_long_api_adapter(self):
        """CONTRACTS §4 的 compute_tradability(df) 长表入口。"""
        md = self.md
        rows = []
        for j, inst in enumerate(md.instruments):
            for i, dt in enumerate(md.dates):
                if not bool(md.alive[i, j]):
                    continue
                rows.append(
                    {
                        "date": dt,
                        "instrument": inst,
                        "open": md.open[i, j],
                        "high": md.high[i, j],
                        "low": md.low[i, j],
                        "close": md.close[i, j],
                        "volume": md.volume[i, j],
                        "amount": md.amount[i, j],
                        "factor": md.factor[i, j],
                        "is_st": bool(md.is_st[i, j]),
                        "list_date": "2020-01-02",  # 早于日历 → 对齐到日历首日，list_days 足够大
                    }
                )
        long_df = pd.DataFrame(rows)
        out = compute_tradability(long_df, calendar=self.dates, cfg=CFG)
        self.assertEqual(len(out), len(long_df))
        for col in ("real_close", "ret_real", "ret_adj", "is_suspended", "is_limit_up", "is_limit_down", "is_one_word_board", "list_days", "amount_20d", "adv_rank", "in_universe"):
            self.assertIn(col, out.columns)
        # 与矩阵实现一致（list_days 起点不同但 >5，不影响涨跌停判定）
        get = lambda dt, inst: out[(out["date"] == dt) & (out["instrument"] == inst)].iloc[0]
        r0 = get("2026-07-03", "SH600001")
        self.assertTrue(bool(r0["is_limit_up"]))
        self.assertTrue(bool(r0["is_one_word_board"]))
        r1 = get("2026-07-01", "SH600004")
        self.assertTrue(bool(r1["is_suspended"]))
        r2 = get("2026-07-06", "SH600002")
        self.assertTrue(bool(r2["is_limit_up"]))
        r3 = get("2026-07-01", "SZ000001")
        self.assertAlmostEqual(float(r3["real_close"]), 10.0 / 1.1, places=4)
        self.assertFalse(bool(r3["is_limit_down"]))


if __name__ == "__main__":
    unittest.main()
