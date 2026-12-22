"""Deterministic monitoring checks with no SDK, network or notification calls."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from observe import log_state
from watch import advance, evaluate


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
                    stream.write('{"type":"runtime_start"}\n')
                cursor = log_state(cursor)
                self.assertNotIn("revision", cursor)
                self.assertNotIn("tick_window", cursor)
            finally:
                os.chdir(previous)


if __name__ == "__main__":
    unittest.main()
