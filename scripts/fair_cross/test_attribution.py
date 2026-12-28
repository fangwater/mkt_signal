"""Offline checks against a built fair_cross binary. No account configuration."""
import json
import os
import struct
import subprocess
import tempfile
import unittest
from pathlib import Path

import attribution as a
import pricing_example

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
BIN = Path(os.environ.get("FAIR_CROSS_BIN", ROOT/"target/debug/fair_cross"))
TAPES = ROOT/"src/bin/fair_cross"
NATIVE = HERE/"account_synthetic.jsonl"
FILLS = HERE/"flexible_synthetic_fills.csv"


class Attribution(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.d = Path(temp.name)

    def exercise(self, name="flexible", tape=TAPES/"flexible.jsonl", asset="XAUUSDT", run=2752, ok=True, retain=False):
        root = self.d/name
        cmd = [BIN, "--replay", tape, "--budget", "10", "--symbol", asset, "--run-id", str(run), "--audit-dir", root]
        if retain:
            cmd.append("--retain-original")
        result = subprocess.run(cmd, capture_output=True)
        self.assertEqual(result.returncode == 0, ok, result.stderr)
        self.assertEqual((root/"complete").exists(), ok)
        if ok:
            actions = [v for line in result.stdout.splitlines() for v in json.loads(line).get("actions", [])]
            self.assertEqual([v["from_key"] for v in actions],
                             [r["from_key"] for r in a.read_lines(root/"decisions.jsonl") if r["key"]["action"] != "retain"])
            self.output = [json.loads(line) for line in result.stdout.splitlines()]
        return root

    def test_dedup_fifo_report_fees_and_cancel_in_flight(self):
        root = self.exercise()
        m, events, _ = a.load(root)
        r = a.reports(root, events)
        self.assertEqual(r[8, 3]["cancel_pending"], 4)
        self.assertEqual(events[4]["causes"], ["local_edge"])
        self.assertEqual(events[4]["price_checks"], 256)
        fill = self.d/"executions.csv"
        original = FILLS.read_text()
        fill.write_text(original+original.splitlines()[1]+"\n")
        s = a.generate(root, self.d/"report", fill)
        self.assertEqual(s["paired_net"], "0.670")
        pairs, unpaired = a.pair_fills(fill, m, events, r)
        self.assertEqual([p["open_decision"] for p in pairs], [2, 2, 1])
        self.assertFalse(unpaired)
        self.assertEqual(pairs[0]["close_cancel"], 4)
        for bad in (original+"2752,2,1,5,demo1,5,101,0.2\n", original.replace("2752,2", "2751,2"),
                    original.replace("5,99.98", "4,99.98"), original.replace("0.005", "NaN")):
            fill.write_text(bad)
            with self.assertRaises(ValueError):
                a.pair_fills(fill, m, events, r)

    def test_report_link_and_acknowledged_amend(self):
        root = self.exercise("example", TAPES/"example.jsonl")
        m, events, _ = a.load(root)
        r = a.reports(root, events)
        self.assertEqual([r[8, i]["version_by"] for i in [1, 2]], [3, 4])
        self.assertEqual(r[8, 1]["version"], 2)
        fill = self.d/"fills"
        fill.write_text("run,order,version,event,trade_id,qty,price,fee\n"
                        "2752,1,2,8,1,5,99.98,0\n2752,2,2,8,2,5,99.99,0\n2752,3,1,9,3,10,100.02,0.02\n")
        pairs, rest = a.pair_fills(fill, m, events, r)
        self.assertEqual([(p["open_decision"], p["close_decision"]) for p in pairs], [(3, 5), (4, 5)])
        self.assertFalse(rest)
        self.assertEqual(pairs[1]["close_fee"], a.Decimal("0.01"))

    def test_fail_closed_on_key_mismatch_and_no_complete(self):
        root = self.exercise()
        k = root/"from_key.bin"
        raw = k.read_bytes()
        for bad in (raw[1:], raw+raw[-1:], raw[:40]+b"X"+raw[41:]):
            k.write_bytes(bad)
            with self.assertRaises(ValueError):
                a.load(root)
        k.write_bytes(raw)
        (root/"complete").unlink()
        with self.assertRaises(FileNotFoundError):
            a.load(root)

    def test_partial_fill_while_amending_is_ambiguous(self):
        tape = self.d/"amend"
        src = (TAPES/"example.jsonl").read_text().splitlines()[:4]
        tape.write_text("\n".join(src+[json.dumps(dict(event="report", state="done", id=1, filled=1))]))
        root = self.exercise(tape=tape)
        m, events, _ = a.load(root)
        r = a.reports(root, events)
        self.assertTrue(r[5, 1]["ambiguous_version"])
        fill = self.d/"fills"
        fill.write_text("run,order,version,event,trade_id,qty,price,fee\n2752,1,1,5,1,1,99.97,0\n")
        with self.assertRaises(ValueError):
            a.pair_fills(fill, m, events, r)

    def test_risk_stop_beats_price_reversal_and_duplicate_terminal(self):
        tape = self.d/"stop"
        src = (TAPES/"flexible.jsonl").read_text().splitlines()[:1]
        src += [json.dumps(dict(event="protect"))]
        book = json.loads(src[0])
        book["bitget"]["fair"] = 99.9
        src += [json.dumps(book), json.dumps(dict(event="report", state="live", id=1, filled=0,
                                                   price=99.97, exchange_id=10))]
        done = json.dumps(dict(event="report", state="done", id=1, filled=0))
        tape.write_text("\n".join(src+[done, done]))
        root = self.exercise(tape=tape)
        _, events, _ = a.load(root)
        self.assertEqual(events[2]["causes"], ["risk_stop", "fair_reversed", "local_edge"])
        self.assertEqual(len(list(a.read_lines(root/"reports.jsonl"))), 2)

    def test_in_flight_reconciliation_and_unpaired_qty(self):
        tape = self.d/"recon"
        src = (TAPES/"flexible.jsonl").read_text().splitlines()[:7]
        src.append(json.dumps(dict(event="report", state="reconciled", id=3, filled=2, price=100.02, exchange_id=1003)))
        tape.write_text("\n".join(src))
        root = self.exercise(tape=tape)
        m, events, _ = a.load(root)
        r = a.reports(root, events)
        self.assertEqual(r[8, 3]["cancel_pending"], 4)
        fill = self.d/"fills"
        fill.write_text("\n".join(FILLS.read_text().splitlines()[:3]))
        pairs, rest = a.pair_fills(fill, m, events, r)
        self.assertEqual((rest[0]["qty"], rest[0]["fee"]), (3, a.Decimal("0.003")))
        self.assertEqual(pairs[0]["net"], a.Decimal("0.076"))

    def test_three_venue_native_account_and_retention(self):
        root = self.exercise("native", NATIVE, retain=True)
        m, events, _ = a.load(root)
        expected = a.reports(root, events)
        self.assertEqual(events[3]["key"]["action"], "retain")
        self.assertEqual(events[3]["old_price"], 99.97)
        self.assertEqual(expected[13, 3]["cancel_pending"], 5)
        self.assertEqual(expected[13, 3]["from_key"], events[4]["from_key"])
        self.assertEqual(expected[17, 1]["from_key"], events[1]["from_key"])
        self.assertEqual(expected[10, 2]["account"]["event_us"], 1780000000090000)
        # Duplicate TradeLite before the fill report and repeated retain produce no action.
        self.assertTrue(all(r["actions"] == [] and r["net"] == 0 for r in self.output[4:9]))
        self.assertEqual(self.output[-2]["positions"], [5, -3, -2])
        self.assertEqual(self.output[-1]["live_or_pending"], 0)
        summary = a.generate(root, self.d/"report")
        self.assertEqual(summary["trade_lite"], 5)
        self.assertEqual(summary["paired_net"], "0.0680")
        self.assertTrue(summary["executions_complete"])
        with self.assertRaises(ValueError):
            a.generate(root, self.d/"mix", FILLS)
        path = root/"uniform.bin"
        raw = path.read_bytes()
        key = bytes.fromhex(events[1]["from_key"][4:])
        path.write_bytes(raw.replace(key, bytes(64)))
        with self.assertRaises(ValueError):
            a.execution_rows(root, m, events, expected)
        base = self.exercise("without", NATIVE)
        self.assertFalse(a.load(base)[0]["retain_original"])
        self.assertEqual(self.output[4]["actions"][0]["action"], "cancel")

    def test_native_missing_fee_or_unresolved_trade_does_not_manufacture_pnl(self):
        for name in ("fee", "quantity", "order"):
            lines = list(a.read_lines(NATIVE))
            if name == "fee":
                del lines[-1]["fee"]
            elif name == "quantity":
                lines.pop()
            else:
                del lines[-2]
            path = self.d/(name+".jsonl")
            path.write_text("\n".join(map(json.dumps, lines)))
            root = self.exercise(name, path, retain=True)
            result = a.generate(root, self.d/(name+"-report"))
            self.assertFalse(result["executions_complete"])
            self.assertIsNone(result["paired_net"])
            self.assertFalse((self.d/(name+"-report")/"pairs.csv").exists())

    def test_native_bad_identity_clock_envelope_and_volume_are_rejected(self):
        cases = [(1, "native_per_lot", 0.3), (7, "base_per_lot", 1),
                 (8, "fee", 1), (9, "recv_us", 1), (13, "report_event", 100)]
        for i, (idx, name, replacement) in enumerate(cases):
            lines = list(a.read_lines(NATIVE))
            lines[idx][name] = replacement
            tape = self.d/"bad"
            tape.write_text("\n".join(map(json.dumps, lines)))
            self.exercise("bad%d" % i, tape, ok=False, retain=True)
        # Alter scope, venue, symbol, client ID, side, execution type, status and exchange order ID.
        for i, (idx, offset, replacement) in enumerate([
                (1, 4, 11), (1, 16, 6), (1, 29, 89), (1, 44, 3), (1, 52, 0), (1, 55, 99),
                (1, 56, 0), (16, 36, 71), (1, None, 1), (1, None, -1)]):
            lines = list(a.read_lines(NATIVE))
            data = bytearray.fromhex(lines[idx]["frame_hex"])
            if offset is None:
                data = data+b"X" if replacement > 0 else data[:-1]
            else:
                data[offset] = replacement
            lines[idx]["frame_hex"] = data.hex()
            tape = self.d/"bad"
            tape.write_text("\n".join(map(json.dumps, lines)))
            self.exercise("wire%d" % i, tape, ok=False, retain=True)

    def test_multiple_deltas_need_an_unambiguous_trade_link(self):
        frames = list(a.read_lines(NATIVE))
        # Split the Bitget fill into two native increments, 2 and 3 common lots.
        order, trade = frames[16:18]
        partial = bytearray.fromhex(order["frame_hex"])
        partial[55:57] = bytes((5, 2))
        struct.pack_into("<d", partial, 74, 0.2)
        first = bytearray.fromhex(trade["frame_hex"])
        first[52:57] = b"10501"
        second = bytearray.fromhex(trade["frame_hex"])
        struct.pack_into("<d", first, len(first)-8, 0.2)
        struct.pack_into("<d", second, len(second)-8, 0.3)
        lines = frames[:2]+[dict(order, frame_hex=partial.hex()), order,
                            dict(trade, frame_hex=first.hex(), fee=0.0), dict(trade, frame_hex=second.hex(), fee=0.0)]
        tape = self.d/"partial-orders"
        for explicit in (False, True):
            if explicit:
                lines[-2]["report_event"] = 3
                lines[-1]["report_event"] = 4
            tape.write_text("\n".join(map(json.dumps, lines)))
            root = self.exercise("split"+str(explicit), tape)
            result = a.generate(root, self.d/("split-report"+str(explicit)))
            self.assertEqual(result["executions_complete"], explicit)
            self.assertIsNone(result["paired_net"])
            self.assertEqual(result["residual_lots"], 2 if explicit else None)
            self.assertEqual(bool((root/"uniform.bin").stat().st_size), explicit)
            self.assertEqual(self.output[-1]["net"], 5)

    def test_keep_is_subordinate_to_stop_and_confirmation(self):
        lines = list(a.read_lines(NATIVE))[:6]
        lines.extend([dict(event="protect"), dict(event="report", id=1, state="done", filled=1)])
        tape = self.d/"stop"
        tape.write_text("\n".join(map(json.dumps, lines)))
        root = self.exercise("stop-run", tape, retain=True)
        _, events, _ = a.load(root)
        self.assertEqual(events[3]["key"]["action"], "retain")
        self.assertEqual(events[4]["causes"], ["risk_stop", "hedge_edge"])
        report = a.reports(root, events)[8, 1]
        self.assertEqual((report["version_by"], report["cancel_pending"]), (1, 4))

    def test_pricing_to_paper_carries_original_factors(self):
        path = self.d/"market"
        pricing_example.generate(path, True)
        sym = json.loads((path/"symbols.json").read_text())
        sym["assets"][0]["bitget"] = "AUSDT"
        (path/"symbols.json").write_text(json.dumps(sym))
        config = json.loads((path/"config.json").read_text())
        bars = config["targets"][0]["bars"]
        bars.extend([dict(b, venue="bitget") for b in bars if b["venue"] == "gate"])
        (path/"config.json").write_text(json.dumps(config))
        tape = self.d/"market.data"
        with tape.open("w") as out:
            def emit(**frame):
                print(json.dumps(frame), file=out)
            for i in range(1_080):
                t = pricing_example.T+50_000*i
                mid = 100.+((i % 12)-6)*.003
                if i == 0:
                    emit(visible_us=t, venue=0, asset=0, symbol="AUSDT", stream="tf", update_id=1,
                         match_us=t-2000, seq=0, kind=2, bid=100., bid_size=1., side=1)
                for j, (v, sym, price) in enumerate([(0, "BUSDT", 100.), (0, "AUSDT", mid), (1, "ASPOT", 100.016),
                                                     (2, "AUSDT", 100. if i != 1078 else 99.93), (3, "A_USDT", 100.)]):
                    emit(visible_us=t, seq=3*i+j+1 if j < 3 else 2*i+j-3, asset=int(j == 0), symbol=sym, venue=v,
                         kind=1, update_id=i+1, stream="tf", match_us=t-2_000, send_us=t-1_000,
                         bid=price-.01, ask=price+.01, bid_size=3., ask_size=1.)
                emit(visible_us=t, stream="sip", seq=i, symbol="B", sip_ns=(t-50_000)*1000,
                     bid=99.99, ask=100.01, bid_size=3., ask_size=1.)
            emit(visible_us=t+5_000, stream="timer")
        probe = self.d/"probe"
        r = subprocess.run([BIN, "--pricing", path/"config.json", "--events", tape, "--audit-dir", probe,
                            "--run-id", "9001"], check=True, capture_output=True)
        a.load(probe)
        rows = [json.loads(line) for line in r.stdout.splitlines()]
        last = [r for r in rows if r["close"] == "bitget"][-2]
        self.assertEqual(last["price"]["bitget"]["quote"]["bid"],99.93-.01)
        self.assertEqual(last["price"]["decision_us"],last["visible_us"])
        leg = last["price"]["bitget"]
        ref = leg["decision_fair"][0]
        self.assertEqual(ref["sources"], 3)
        self.assertNotEqual(ref["fair"], leg["fair_price"])
        self.assertTrue(ref["spot_bp"] and ref["us_bp"])
        paper = self.d/"linked"
        paper.write_text(json.dumps(dict(event="priced_book", row=last))+"\n")
        root = self.exercise("matched", paper, "AUSDT")
        _, events, _ = a.load(root)
        self.assertEqual(events[1]["model"]["pricing_seq"], last["seq"])
        self.assertAlmostEqual(events[1]["test"]["fair"], ref["fair"])
        self.assertEqual(events[1]["model"]["pricing_run"], 9001)
        self.exercise("mismatch", paper, "BUSDUSDT", ok=False)
        self.exercise("same-run", paper, "AUSDT", run=9001, ok=False)
        paper.write_text(paper.read_text()*2)
        self.exercise("duplicate", paper, "AUSDT", ok=False)


if __name__ == "__main__":
    unittest.main()
