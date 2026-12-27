"""验证离线匹配不会把成交、重发和跨版本回报当作报撤样本。"""

import unittest

from trial_latency import analyze, distribution, pair


def sent(n, action, price=101):
    return {
        "event": "intent",
        "at": n * 1000,
        "intent": {
            "price": price,
            "key": {
                "time_us": n * 1000 - 41, "decision": n, "opened_by": 1,
                "venue": 1, "role": "entry", "action": action,
            },
        },
    }


def ack(at, action, success=True):
    return {"event": "response", "action": action, "at": at, "success": success}


def update(at, state="NEW", price=101, filled=0):
    return {
        "event": "private", "at": at, "venue_event_us": at // 1000 * 1000,
        "status": state, "terminal": state != "NEW", "price": price, "cumulative": filled,
    }


class Latency(unittest.TestCase):
    def test_reversed_ack_and_private(self):
        rows, fills = pair([
            sent(1, "place"), update(1400), sent(2, "amend", 102),
            ack(2100, "place"), ack(2700, "amend"), update(2750, price=102),
            sent(3, "cancel"), update(3910, "CANCELED"), ack(5400, "cancel"),
        ])
        self.assertEqual(fills, [])
        self.assertEqual([r["private_us"] for r in rows], [400, 750, 910])
        self.assertEqual([r["ack_us"] for r in rows], [1100, 700, 2400])
        self.assertEqual(rows[1]["dispatch_us"], 41)
        self.assertEqual(rows[2]["send_event_us"] + rows[2]["event_read_us"], 910)

    def test_missing_or_ambiguous(self):
        rows, _ = pair([
            sent(1, "amend"), update(1250, price=100), sent(2, "amend"),
            ack(2500, "amend"), update(2670), update(2680), ack(2820, "amend"),
        ])
        self.assertTrue(all(r["private_us"] is r["ack_us"] is None for r in rows))

    def test_fill_is_not_a_cancel(self):
        rows, fills = pair([
            sent(1, "cancel"), ack(1630, "cancel", False),
            update(2400, "FILLED", filled=0.2), update(2410, "FILLED", filled=0.2),
        ])
        self.assertEqual(fills, [400])
        self.assertIsNone(rows[0]["private_us"])
        self.assertIsNone(rows[0]["ack_us"])

    def test_empty_run_and_unknown_legacy_id(self):
        counts = {op: [0, 0, 0] for op in ("place", "amend", "cancel", "private", "replies")}
        rows, summary = analyze([dict(mode="trial", run=5, trading=True, complete=True,
                                      counts=counts, latency_us={"gate": {}})])
        self.assertEqual((rows, summary["actions"]), ([], {}))
        self.assertEqual(summary["market_us"], {"gate": {}})
        with self.assertRaisesRegex(ValueError, "no order key"):
            analyze([{"event":"private"}])

    def test_historical_gate_does_not_pollute_private_times(self):
        counts = {op: [0, 0, 0] for op in ("place", "amend", "cancel", "private", "replies")}
        counts["prior_gate_reports"] = 1
        end = dict(mode="trial", run=5, trading=True, complete=True, start=80_000_000,
                   counts=counts, latency_us={})
        old = dict(update(9_000_000), venue=1, order=8, prior_flat=True)
        self.assertEqual(analyze([old, end])[0], [])
        for row in (dict(old, cumulative=0.1), dict(old, venue=0),
                    dict(old, venue_event_us=20_000_000)):
            with self.assertRaisesRegex(ValueError, "invalid prior Gate"):
                analyze([row, end])
        with self.assertRaisesRegex(ValueError, "prior Gate count"):
            analyze([end])

    def test_quantiles(self):
        self.assertEqual(distribution([]), {"n": 0})
        self.assertIsNone(distribution([0, 6])["p95"])
        self.assertEqual(distribution([0, 11])["p50"], 5.5)
        self.assertEqual(distribution(range(1, 101))["p99"], 99)
        self.assertEqual(distribution([-10, 10])["neg"], 1)


if __name__ == "__main__":
    unittest.main()
