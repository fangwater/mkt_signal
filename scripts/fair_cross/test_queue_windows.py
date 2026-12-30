import copy
import json
import os
from pathlib import Path
import subprocess
import unittest

from attribution import KEY, unpack
from queue_windows import windows


def journal():
    raw = KEY.pack(b"FCK\0", 2, 1, -1, 1, 7, 2, 11, 1, 1200, 1, 0, 11, 3, 1 << 11, 1)
    key = unpack(raw)
    first = dict(sent_us=1200, entry_us=3000, ack_us=4100, as_of_us=4100, price=100.,
                 side=-1, at_ack=2, count=2, before=0, after=None, error=None, supplement=False)
    second = dict(first, as_of_us=5500, count=4, before=2, after=3, supplement=True)

    def chunk(w, offset, *events):
        return dict(event="queue_window", evidence=dict(key=key, version=2, window=w),
                    offset=offset, events=list(events))

    return [
        dict(event="intent", intent=dict(key=key), at=1225, from_key=raw.hex()),
        chunk(first, 0, dict(kind="submit", visible_us=1200, top=dict(source_us=1000))),
        chunk(first, 1, dict(kind="trade", source_us=3000, visible_us=4000)),
        chunk(second, 2, dict(kind="bbo", visible_us=4400, top=dict(source_us=2000)),
              dict(kind="bbo", visible_us=5500, top=dict(source_us=5000))),
    ]


class QueueWindows(unittest.TestCase):
    def test_file_replay_distinguishes_exchange_new_from_local_receipt(self):
        root = Path(__file__).resolve().parent
        binary = os.environ.get("PRE_TRADE_BIN", root.parents[1] / "target/debug/pre_trade")
        frame = json.loads((root / "sizing_tape.jsonl").read_text().splitlines()[0])
        t = frame["now_us"]

        def book(source, size):
            def level(bid, qty, fair):
                return dict(bid=bid, ask=round(bid+0.02, 2), bid_size=qty, ask_size=3.,
                            source_us=t+source, fair=fair)
            return dict(event="book", bitget=level(99.97, size, 100.), binance=level(100.,3.,100.01))

        events = [frame, dict(now_us=t+1000, input=book(1000,3.)),
                  dict(now_us=t+4000, input=book(3000,6.)),
                  dict(now_us=t+7000, input=dict(event="public", venue=0, side=-1,
                                                source_us=t+6000, price=99.97, quantity=1.)),
                  dict(now_us=t+8000, input=dict(event="report", id=1, state="live", filled=0,
                                                venue_event_us=t+5000)),
                  dict(now_us=t+9000, input=book(8000,17.))]
        command = [binary, "--fair-cross", "replay", "--plan", root / "sizing_plan.json",
                   "--tape", "/dev/stdin", "--run-id", "42"]
        result = subprocess.run(command, input="".join(json.dumps(e)+"\n" for e in events),
                                text=True, capture_output=True, timeout=30, env={"TZ": "UTC"})
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [json.loads(r) for r in result.stdout.splitlines()]
        first, second = list(windows(rows))
        self.assertEqual(first["origin"], "replay")
        self.assertEqual(first["window"]["entry_us"], t+5000)
        self.assertEqual(first["window"]["ack_us"], t+8000)
        self.assertEqual(first["events"][first["window"]["before"]]["top"]["bid_size"], 6.)
        self.assertEqual(first["events"][-1]["kind"], "trade")
        self.assertIsNone(first["window"]["after"])
        self.assertEqual(second["events"][second["window"]["after"]]["top"]["bid_size"], 17.)
        self.assertEqual(rows[-1]["fill_seq"], 0)

    def test_does_not_retroactively_change_the_prefix(self):
        first, second = list(windows(journal()))
        self.assertEqual((len(first["events"]), len(second["events"])), (2, 4))
        self.assertEqual((first["window"]["before"], second["window"]["before"]), (0, 2))
        self.assertEqual(first["dispatch_us"], 1225)
        self.assertEqual(first["version"], 2)
        self.assertEqual(first["from_key"], second["from_key"])

    def test_rejects_gaps_future_observations_and_mixed_versions(self):
        cases = [journal()[:2], journal()[0:1] + journal()[-1:]]
        for i in range(4):
            rows = copy.deepcopy(journal())
            if i == 0:
                rows[1]["evidence"]["version"] = 1
            elif i == 1:
                rows[2]["events"][0]["visible_us"] = 5000
            elif i == 2:
                rows[3]["evidence"]["window"]["after"] = 2
            else:
                rows[0]["from_key"] = "00" * KEY.size
            cases.append(rows)
        for rows in cases:
            with self.assertRaises(ValueError):
                list(windows(rows))


if __name__ == "__main__":
    unittest.main()
