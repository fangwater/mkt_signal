"""Binance 路径对照只使用合成时间戳和订单。"""
import importlib.util
import unittest

from compare_binance_latency import clock, compare, native_cohorts, rx_active, stats


class Comparison(unittest.TestCase):
    def test_signed_event_clock_and_uncut_tail(self):
        self.assertEqual(clock(5000, 4800, 7000), (5000, -200, 2200, 2000))
        with self.assertRaises(ValueError):
            clock(5000, 4800, 4999)
        s = stats([-100, 1000, 1001, 200000])
        self.assertEqual((s["negative"], s["gt100"], s["p50"]), (1, 1, 1.0005))
        self.assertIsNone(s["p95"])
        self.assertIsNone(s["p99"])
        self.assertEqual(stats(range(1, 21))["p95"], .019)

    def test_hour_and_weekday_at_dispatch(self):
        hour = 3_600_000_000
        def row(h, us):
            return clock(h*hour, h*hour, h*hour + us)
        c = compare([row(1, 1000), row(25, 3000), row(3, 4000)], [row(169, 4700)])
        self.assertEqual(c["delta_p50"], dict(all=1.7, same_hour=2.7, same_weekday_hour=3.7))
        self.assertIsNone(compare([row(1, 1000)], [row(3, 2000)])["delta_p50"]["same_hour"])
        self.assertIsNone(compare([row(1, 1000)], [])["delta_p50"]["all"])

    def test_ioc_fill_without_new_and_multiple_increments(self):
        def place(key):
            return dict(event="intent", at=1000, delivered=True,
                        intent=dict(key=dict(order=key, venue=2, role="protect", action="place")))
        def report(key, status, qty, read, venue=2):
            return dict(event="private", at=read, venue_event_us=read-400, venue=venue,
                        order=key, status=status, cumulative=qty)
        data = [place(1), place(2), report(1, "NEW", 0, 1800, venue=1),
                report(1, "PARTIALLY_FILLED", 1, 3000), report(1, "FILLED", 2, 3100),
                report(2, "NEW", 0, 3500), report(2, "FILLED", 1, 4300)]
        r = rx_active(data)
        self.assertEqual([x[3] for x in r["ioc_first_fill"]], [2000, 3300])
        self.assertEqual([x[3] for x in r["ioc_initial_new"]], [2500])
        with self.assertRaises(ValueError):
            rx_active(data + [place(2)])

    @unittest.skipUnless(importlib.util.find_spec("pandas"), "requires pandas")
    def test_native_order_scoping_and_first_fill(self):
        import pandas as pd
        def row(key, state, t, qty=0, venue="BinanceFutures", typ="MARKET"):
            return dict(client_order_id=key, trading_venue=venue, order_type=typ, status=state,
                        ts_us=t, local_ts=t, update_ts=t-100, create_ts=1000, submit_ts=1200,
                        amount_update=qty)
        rows = [row(1, "NEW", 3400), row(1, "NEW", 3200), row(1, "FILLED", 3500, 1),
                row(1, "PARTIALLY_FILLED", 3300, 1), row(2, "FILLED", 4200, 1),
                row(1, "NEW", 1700, venue="BinanceMargin"), row(3, "NEW", 2000, typ="LIMIT"),
                row(3, "CANCELED", 3000, typ="LIMIT")]
        new, first, info = native_cohorts(pd.DataFrame(rows))
        self.assertEqual([x[3] for x in new], [2200])
        self.assertEqual([x[3] for x in first], [2300, 3200])
        self.assertEqual(info["fills_without_new"], 1)
        self.assertEqual(info["cancel_rows"], 1)
        self.assertEqual(info["unchanged_submit"]["total"], {"n": 0})
        with self.assertRaises(ValueError):
            native_cohorts(pd.DataFrame(rows + [dict(rows[0], create_ts=1500)]))
