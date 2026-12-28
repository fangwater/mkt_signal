"""只使用合成数据。历史拟合测试在 el-dev 的 NumPy 环境执行。"""
import importlib.util
import unittest

from attribution import KEY, unpack
from execution_clocks import windows
from pair_ledger import signal
from test_pair_ledger import sample


class Execution(unittest.TestCase):
    def test_clock_uses_both_actions_and_keeps_tails(self):
        a = {"gate/entry/" + k: dict(send_event_us=dict(n=n, p50=m, p95=t))
             for k, n, m, t in [("place", 59, 956, 14741), ("cancel", 59, 1938, 5156)]}
        self.assertEqual(windows(a, "gate"), dict(horizon_ms=5, stress_horizon_ms=16))
        a["gate/entry/cancel"]["send_event_us"]["p50"] = 7057
        self.assertEqual(windows(a, "gate")["horizon_ms"], 10)
        a["gate/entry/cancel"]["send_event_us"]["n"] = 3
        self.assertIsNone(windows(a, "gate")["horizon_ms"])
        self.assertIsNone(windows(a, "bitget")["horizon_ms"])

    def test_advice_and_real_cancel_are_distinct(self):
        session, rows, _ = sample()
        row = rows[0]
        a = row["intent"]
        raw = KEY.pack(b"FCK\0", 3, 0, 1, 1, 7, 5, 11, 1, 1100000, 1, 0, 0, 3, 1, 1)
        row["from_key"] = raw.hex()
        a["key"] = unpack(raw)
        a["remaining"] = 1
        a["sizing"].update(lots=1, limit="none")
        a["pair"].update(signal_cap=1)
        self.assertNotIn("execution", signal(row, session))
        a["execution"] = {"advice": "poor_coverage", "applied": False}
        self.assertIsNone(signal(row, session)["risk_detail"])
        a["execution"]["applied"] = True
        self.assertIn("RX", signal(row, session)["risk_detail"])
        a["pair"].update(open_lock={"unimmr": 1})
        self.assertIn("UniMMR", signal(row, session)["risk_detail"])


@unittest.skipUnless(importlib.util.find_spec("numpy"), "requires el-dev numerical environment")
class History(unittest.TestCase):
    def test_drop_one_day_separates_missing_from_negative(self):
        import numpy as np
        from fit_execution import retention_by_day
        w = np.full((6,3), 1/3)
        # 负均值依赖单日时，去掉那一天应恢复正值。未配对样本没有收益标签。
        net = np.array([-20., 1., 1., 1., 1., np.nan])
        mean, upper, complete, days = retention_by_day(w, net, np.arange(6))
        self.assertEqual((complete, days), (5, 5))
        np.testing.assert_allclose(mean, -3.2)
        np.testing.assert_allclose(upper, 1.)
        self.assertEqual(retention_by_day(w, net, np.zeros(6))[3], 1)

    def test_only_full_rx_fifo_matches_after_report_are_complete(self):
        import numpy as np
        from execution_history import FILL, outcomes
        # 每个方向和标的独立。余额不足、过早、过晚和另一卫星均不得记为足量 RX。
        rows, purposes = [], []
        def add(asset, side, venue, t, qty=1., role=0, purpose=0, price=100.):
            f = np.zeros(1, dtype=FILL)
            for k, v in dict(id=len(rows)+1, asset=asset, side=side, v=venue, role=role,
                             t=t, report=t+10, price=price, qty=qty).items():
                f[k] = v
            rows.append(f)
            purposes.append(purpose)
        for asset in range(6):
            add(asset, 1, 0, 10)
        add(0, -1, 2, 20, .3, purpose=2)
        add(0, -1, 2, 22, .7, role=2)
        add(1, -1, 2, 22, .99, role=2)
        add(2, -1, 2, 19, purpose=2)
        add(3, -1, 2, 5011, purpose=2)
        add(4, -1, 1, 20, purpose=3)
        add(6, -1, 1, 10)
        add(6, -1, 1, 11)
        add(6, 1, 2, 21, 1.5, purpose=2, price=99.99)
        ids, pnl = outcomes(np.concatenate(rows), np.array(purposes))
        by_id = dict(zip(ids, pnl))
        self.assertEqual(set(by_id), set(range(6)) | {12, 13})
        self.assertAlmostEqual(by_id[0], .3 * .7 + .7 * (.5 - .88))
        self.assertAlmostEqual(by_id[12], 1.69998)
        self.assertTrue(all(np.isnan(by_id[i]) for i in (1, 2, 3, 4, 5, 13)))


if __name__ == "__main__":
    unittest.main()
