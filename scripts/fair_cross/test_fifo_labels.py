"""合成撮合与两次归档核量案例。仅离线数据，不依赖订单服务。"""
from pathlib import Path
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from execution_history import BOOK, FILL
from fifo_labels import TRADE, capacity, cell, exclusions, grid, outcomes, parent_fills, size
from fit_decisions import fit_fifo


def instrument(mode="both"):
    rx = dict(enabled=True, native_atoms_per_lot=1_000_000, native_step_atoms=1_000_000,
              min_lots=1, max_order_lots=5000, min_notional=5., maker_fee_bp=-.2, taker_fee_bp=.88)
    return dict(base_atoms_per_lot=1_000_000, contracts=[rx.copy(), rx.copy(), rx],
                rx_small_ioc=mode)


class FifoLabels(unittest.TestCase):
    def test_spcx_and_aaoi_must_resize_before_pricing(self):
        # 两次 Gate 首次检查都仅在全方向整仓假设下过旧表。
        qty = np.array([.18, 1.27])
        depth = np.array([.04, .43])
        px = np.array([139.96, 35.26])
        s = size(grid(instrument()), qty, np.ones(2), px-.01, px, depth, .5)
        np.testing.assert_array_equal(s["quarter_lots"], [4, 31])
        np.testing.assert_array_equal(s["depth_cap_lots"], [2, 21])
        np.testing.assert_array_equal(s["size_block"], ["below_minimum", "pass"])
        np.testing.assert_array_equal(s["executable"], [0., .21])
        row = pd.DataFrame([dict(v=1, later=False, ahead=0., total=4.25, qty=1.27)])
        self.assertEqual(cell(row, row.qty.to_numpy(), depth[1:]/.31, False)[0], 50)
        self.assertEqual(cell(row, s["parent"][1:], s["depth_ratio"][1:], False)[0], 54)
        for spare, expected in [(False, 50), (True, 54)]:
            self.assertEqual(cell(row, s["parent"][1:], s["depth_ratio"][1:], False,
                                  spare=np.array([spare]))[0], expected)

    def test_grid_scale_and_direction(self):
        spec = instrument("long")
        # 卫星以 0.001 为步长，RX 按 0.01 下单，记账单位为 0.001。
        spec["contracts"][0]["native_step_atoms"] = 100_000
        g = grid(spec)
        self.assertEqual((g["base_atoms_per_lot"], g["step_lots"]), (100_000, 10))
        price = np.full(5, 100.)
        s = size(g, np.array([.031, .33, .33, .33, .33]), np.array([-1, -1, -1, 1, -1]),
                 price, price, np.array([.13, .019, .09, .13, .13]), .5)
        np.testing.assert_array_equal(s["size_block"],
                                      ["below_step", "depth", "below_minimum", "orphan_grid", "pass"])
        self.assertEqual(s["executable_lots"][-1], 60)
        self.assertAlmostEqual(s["depth_ratio"][-1], .13/.06)

    def test_order_cap_is_a_veto_after_depth(self):
        g = grid(instrument())
        g["max_lots"] = 6
        px = np.full(2, 100.)
        s = size(g, np.full(2, .33), np.ones(2), px, px, np.array([.13, .18]), .5)
        np.testing.assert_array_equal(s["size_block"], ["pass", "order_cap"])
        np.testing.assert_array_equal(s["executable_lots"], [6, 0])

    def test_parent_and_executable_use_different_rust_rounding(self):
        px = np.array([100.])
        s = size(grid(instrument()), np.array([.35]), np.ones(1), px, px, np.array([.16]), .5)
        self.assertEqual(s["parent"][0], .01*35)
        self.assertGreater(s["parent"][0], .35)
        self.assertEqual(s["depth_ratio"][0], 2.)

    def test_same_millisecond_and_queue_priority(self):
        q = np.array([(10, 0, 10., 11., 2., 5.), (12, 0, 10., 11., 1., 1.),
                      (14, 2, 10., 11., 1., 1.), (15, 0, 9., 11., 1., 1.)], dtype=BOOK)
        trades = np.array([(10, 1, 11., 10.), (11, 1, 11., 3.), (12, -1, 10., 1.),
                           (13, -1, 11., 9.), (14, 1, 11., 3.), (15, 1, 11., 10.),
                           (15, -1, 10., 4.), (16, -1, 10., 5.)], dtype=TRADE)
        # 到场同毫秒的逐笔不计。盘口缩量不推进前量。离档同毫秒先计逐笔。
        x = capacity(q, trades, np.array([10, 10, 10, 10, 10]), np.array([16, 16, 13, 10, 16]),
                     np.array([1, -1, 1, 1, 1]), np.array([11., 10., 11., 11., 12.]))
        np.testing.assert_array_equal(x, [1., 3., 0., 0., 0.])

    def test_parent_pending_fill_and_deadline(self):
        rows = pd.DataFrame(dict(id=[8, 4], t=[100, 101], side=[1, -1],
                                 v=[0, 1], asset=[0, 0], lag=[9., np.nan]))
        f = np.zeros(4, dtype=FILL)
        f["id"] = [9, 8, 8, 8]
        f["side"] = 1
        f["t"] = [98, 99, 200, 201]
        f["report"] = f["t"] + 10
        f["qty"] = [1., .03, .05, .08]
        source, first, wait = parent_fills(rows, f)
        np.testing.assert_allclose(source, [.08, 0.])
        np.testing.assert_array_equal(first, [.03, 0.])
        np.testing.assert_array_equal(wait, [109, 201])
        with self.assertRaisesRegex(ValueError, "callback"):
            parent_fills(rows.assign(lag=0.), f)

    def test_relabel_all_amounts_and_excess_penalty(self):
        q = np.array([.31, .21, .21, .21])
        book = np.array([(0, 0, 100., 100.01, 1., 1.)] * 4, dtype=BOOK)
        terminal = book.copy()
        terminal["f2"][-1], terminal["f3"][-1] = 99.8, 99.9
        y = outcomes(q, np.array([.25, .25, .25, 0.]), np.array([.24, .24, .24, 0.]),
                     np.full(4, .01), np.array([.22, .22, .20, .20]),
                     np.full(4, .23), np.full(4, .22), np.ones(4), book, book, terminal, -.2, .88)
        np.testing.assert_array_equal(y["both"], [False, True, True, False])
        np.testing.assert_array_equal(y["wrong"], [False, False, False, True])
        np.testing.assert_allclose(y["parent_qty"], [.25, .21, .21, 0.])
        np.testing.assert_allclose(y["early_qty"], [.23, .21, .21, .21])
        np.testing.assert_allclose(y["wait_qty"], [.22, 0., .21, 0.])
        self.assertAlmostEqual(y["value"][1], (100 + .2*100.01 + .88*100)/100.005)
        self.assertEqual(y["value"][2], 0.)
        self.assertGreater(y["raw"][3], 0.)
        self.assertEqual(y["value"][3], 0.)

    def test_book_age_and_no_new_checkpoint(self):
        rows = pd.DataFrame(dict(plan_asset=[-1, 3, 3, 3], size_block=["missing_plan"] + ["pass"]*3,
                                 age_us=[600000, 500000, 500001, 1], parent=1., ahead=[0., 0., 0., 1.1],
                                 total=1.))
        self.assertEqual(list(exclusions(rows, 500_000)), ["missing_plan", "pass", "stale_book", "queue"])
        self.assertEqual(exclusions(rows, 100_000)[1], "stale_book")

    def test_prior_excludes_blocked_rows_and_counts_distinct_days(self):
        days = [f"2026-09-{d}" for d in (24, 25, 28, 29, 30)]
        plans = {d: {"limits": {"depth_fraction": .5}} for d in days}

        def one(data, d, receipt, plan):
            return pd.DataFrame(dict(day=d, cell=[54, 54, -1], block=["pass", "pass", "depth"],
                                     a=[True, d == days[0], True], both=[d in days[:2], d == days[0], True],
                                     value=[1., -.5, 20.], value2=[1., .25, 400.]))

        with patch("fit_decisions.read", return_value=dict.fromkeys(days)), patch("fit_decisions.fifo_day", one):
            table, audit = fit_fifo(Path("."), days, plans)
        self.assertEqual(len(audit), 15)
        self.assertEqual(len(table), 96)
        self.assertEqual(table[50], [0., .5, 0., 0., 0.])
        mu = 2.5/260
        np.testing.assert_allclose(table[54], [10., 6.5/11, mu, ((6.25/260-mu**2)/260)**.5, 2.])
        plans[days[-1]]["limits"]["depth_fraction"] = .4
        with self.assertRaisesRegex(ValueError, "depth fraction"):
            fit_fifo(Path("."), days, plans)


if __name__ == "__main__":
    unittest.main()
