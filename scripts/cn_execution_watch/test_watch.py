"""Deterministic monitoring checks with no SDK, network or notification calls."""
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

from observe import log_state
from watch import CST, advance, deliverable, evaluate, holiday, note_trading_day


class WatchTests(unittest.TestCase):
    def setUp(self):
        self.state = {}
        self.target = (17, {"CZCE:FG703": 1, "CZCE:SF703": -1})
        self.remote = {"issues": {}, "ready": True, "fresh": True,
                       "cursor": {"revision": 17, "tick_window": 10}, "positions": {"CZCE:FG703": 1}}

    def check(self, now=0, active=None):
        return evaluate(self.remote, self.target, {"FG"} if active is None else active, self.state, now)

    def test_night_excludes_day_only_and_detects_excess_position(self):
        self.assertEqual(self.check(), {})
        self.remote["positions"] = {"CZCE:FG701": 1}
        self.assertEqual(set(self.check()), {"position/CZCE:FG701", "position/CZCE:FG703"})
        self.assertFalse(self.check(active=set()))

    def test_tunnel_down_does_not_mask_missing_target_or_unready(self):
        self.remote.update(issues={"dominant": "down"}, ready=False, cursor={"revision": 16})
        self.remote.pop("positions")
        self.assertEqual(set(self.check()), {"dominant", "ready", "revision"})
        self.assertEqual(set(self.check(active=set())), {"dominant"})

    def test_ticks_require_continuous_active_session_with_exposure(self):
        self.assertFalse(self.check())
        self.assertIn("ticks", self.check(105))
        self.remote["cursor"] = {"revision": 17, "tick_window": 22}
        self.assertFalse(self.check(110))
        self.assertFalse(self.check(1000, set()))
        self.assertFalse(self.check(2000))
        self.remote["positions"] = {}
        self.target = (17, {})
        self.assertFalse(self.check(3000))

    def test_delay_dedup_resolution_and_retry(self):
        sent = []
        for now in (0, 59, 60, 90):
            advance(self.state, {"gap": "bad"}, now, sent.append)
        self.assertEqual(sent, [["bad"]])
        advance(self.state, {}, 100, sent.append)
        advance(self.state, {"gap": "bad"}, 120, sent.append)
        def fail(_):
            raise subprocess.TimeoutExpired("fake", 1)
        advance(self.state, {"gap": "bad"}, 180, fail)
        advance(self.state, {"gap": "bad"}, 239, sent.append)
        self.assertEqual(len(sent), 1)
        advance(self.state, {"gap": "bad"}, 240, sent.append)
        self.assertEqual(len(sent), 2)

    def test_viz_is_muted_only_between_sessions(self):
        issues = {"viz": "stale", "remote": "down"}
        def keys(day, hour, minute, active=frozenset()):
            now = datetime(2026, 12, day, hour, minute, tzinfo=CST).timestamp()
            return set(deliverable(issues, active, now))
        for when in ((30, 19, 34), (30, 20, 44), (30, 15, 15), (30, 8, 44), (26, 9, 0)):
            self.assertEqual(keys(*when), {"remote"}, when)
        for when in ((30, 20, 45), (30, 21, 4), (30, 8, 45), (30, 12, 0)):
            self.assertEqual(keys(*when), {"viz", "remote"}, when)
        self.assertEqual(keys(30, 22, 0, {"FG"}), {"viz", "remote"})
        self.assertEqual(keys(30, 19, 34, None), {"viz", "remote"})

    def test_viz_outage_lasting_into_preopen_is_sent(self):
        sent, start = [], int(datetime(2026, 12, 30, 20, 40, tzinfo=CST).timestamp())
        for now in range(start, start + 420, 15):
            advance(self.state, deliverable({"viz": "stale"}, set(), now), now,
                    lambda rows: sent.append(now - start))
        self.assertEqual(sent, [360])

    def test_counter_trading_day_closes_holidays_only(self):
        def at(year, month, day, hour, minute=0):
            return datetime(year, month, day, hour, minute, tzinfo=CST).timestamp()
        def closed(day, learned, *when):
            state = {}
            note_trading_day(state, day, at(*learned))
            return holiday(state, at(*when))
        new_year = ("20270104", (2026, 12, 31, 19, 24))
        for when in ((2026, 12, 31, 21), (2027, 1, 1, 0, 30), (2027, 1, 1, 9), (2027, 1, 1, 21), (2027, 1, 2, 0, 30)):
            self.assertTrue(closed(*new_year, *when), when)
        for when in ((2027, 1, 4, 9), (2027, 1, 4, 14), (2027, 1, 4, 21), (2027, 1, 5, 9)):
            self.assertFalse(closed(*new_year, *when), when)
        # An ordinary weekend keeps Friday night, also when learned after midnight.
        for learned in ((2026, 12, 25, 19), (2026, 12, 26, 0, 20)):
            for when in ((2026, 12, 25, 21), (2026, 12, 26, 1), (2026, 12, 28, 9)):
                self.assertFalse(closed("20261228", learned, *when), when)
        # A Monday holiday cancels the preceding Friday night.
        self.assertTrue(closed("20270105", (2027, 1, 1, 19), 2027, 1, 1, 21))
        # An outdated day, or none, never mutes.
        self.assertFalse(closed("20261231", (2026, 12, 30, 19), 2027, 1, 1, 9))
        self.assertFalse(holiday({}, at(2027, 1, 1, 9)))

    def test_repeated_trading_day_keeps_first_sighting(self):
        for now in (1798716240, 1798800000):
            note_trading_day(self.state, "20270104", now)
        note_trading_day(self.state, None, 1798800000)
        self.assertEqual(self.state["trading_day"], {"day": "20270104", "seen": "20261231"})

    def test_holiday_mutes_viz_but_not_infrastructure(self):
        now = datetime(2027, 1, 1, 10, 0, tzinfo=CST).timestamp()
        issues = {"viz": "stale", "remote": "down"}
        self.assertEqual(set(deliverable(issues, set(), now)), {"viz", "remote"})
        self.assertEqual(set(deliverable(issues, {"FG"}, now, True)), {"remote"})

    def test_close_by_hand_explains_only_missing_lots(self):
        self.remote["positions"] = {}
        self.assertIn("position/CZCE:FG703", self.check())
        self.remote["cursor"]["manual_closes"] = ["CZCE:FG703"]
        self.assertEqual(self.check(), {})
        for lots in (2, -1):
            self.remote["positions"] = {"CZCE:FG703": lots}
            self.assertIn("position/CZCE:FG703", self.check())

    def test_manual_opens_alert_once_and_held_closes_follow_exec(self):
        def order(ident, source, lots, effect, trade=None):
            return {"type": "uniform_order", "client_order_id": ident, "from_key": source, "amount_update": lots,
                    "ttype": 1, "side": 1, "symbol": "FG703", "price": 900.0, "received_us": int(time.time() * 1e6),
                    "extension": {"position_effect": effect, "trade_id": trade}}
        rest = "__unallocated__"
        note = {"type": "exec_quote_decision", "market": "CZCE:FG703"}
        rows = [order(5, "exec:b1", 0, "open"), order(5, rest, 1, "open", " 1"),
                order(6, "observed", 0, "open"), order(6, rest, 2, "open", " 2"), order(7, rest, 1, "close", " 3"),
                {**note, "reason": "manual_close_held"}]
        before = os.getcwd()
        with tempfile.TemporaryDirectory() as root:
            os.chdir(root)
            try:
                Path("logs").mkdir()
                log = Path("logs/trader.log")
                log.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows))
                cursor = log_state({})
                self.assertEqual(list(cursor["manual_opens"]), ["2"])
                self.assertIn("FG703 买开 2 手", cursor["manual_opens"]["2"][1])
                self.assertEqual(cursor["manual_closes"], ["CZCE:FG703"])
                with log.open("a") as f:
                    f.write(json.dumps({**note, "reason": "target_reached"}) + "\n")
                cursor["manual_opens"]["2"][0] -= 901_000_000
                cursor = log_state(cursor)
                self.assertEqual((cursor["manual_closes"], "manual_opens" in cursor), ([], False))
            finally:
                os.chdir(before)

    def test_log_restart_and_partial_lines(self):
        with tempfile.TemporaryDirectory() as folder:
            previous = Path.cwd()
            try:
                os.chdir(folder)
                Path("logs").mkdir()
                path = Path("logs/trader.log")
                path.write_text(json.dumps({"type": "exec_target_accepted", "target": {"target_revision": 17}}))
                cursor = log_state({})
                self.assertNotIn("revision", cursor)
                with path.open("a") as stream:
                    stream.write('\n{"type":"md_latency","ticks":10}\n')
                cursor = log_state(cursor)
                self.assertEqual(cursor["revision"], 17)
                self.assertIn("tick_window", cursor)
                with path.open("a") as stream:
                    stream.write('{"type":"trader_bootstrap_step","stage":"login","trading_day":"20270104"}\n')
                    stream.write('{"type":"runtime_start"}\n')
                    stream.write('{"type":"trader_bootstrap_step","stage":"authenticate","trading_day":""}\n')
                cursor = log_state(cursor)
                self.assertNotIn("revision", cursor)
                self.assertNotIn("tick_window", cursor)
                self.assertEqual(cursor["trading_day"], "20270104")
            finally:
                os.chdir(previous)


if __name__ == "__main__":
    unittest.main()
