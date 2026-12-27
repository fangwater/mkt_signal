"""Local fixtures only. Requires the fair_cross replay binary and pyarrow for export tests."""
import http.client
import json
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest

from analysis_server import Ledger, server
from analysis_data import export, journal
from test_attribution import BIN, NATIVE


class Temp(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name)


class Paper(Temp):
    def replay(self, source=NATIVE):
        path = self.root/"journal"
        subprocess.run([BIN, "--replay", source, "--symbol", "XAUUSDT", "--budget", "10",
                        "--run-id", "7", "--audit-dir", path, "--retain-original"],
                       check=True, capture_output=True)
        return path

    def test_order_chain_and_rebate(self):
        data = journal(self.replay())
        s = data["stats"]
        self.assertEqual((s["verified"], s["matched"], s["pending"], s["residual"]), (5, 3, 2, 0))
        self.assertEqual(str(s["net"]), "0.0680")
        idx = Ledger(data)
        r = json.loads(idx.query(dict(tab="orders", id=1)))
        self.assertEqual((r["lot"], r["amounts"]), (["0.1", "2.0"], ["0.5", "10.0"]))
        r = json.loads(idx.query(dict(tab="fills", id=1)))
        self.assertEqual((r["cancel"], r["decision"]), (5, 4))
        self.assertEqual(json.loads(idx.query(dict(tab="orders", order="1", action="保留原价")))["total"], 1)

    def test_malformed_fill_price_amount_venue_and_liquidity(self):
        root = self.replay()
        path = root/"uniform.bin"
        raw = path.read_bytes()
        first = 4 + int.from_bytes(raw[:4], "little")
        start = 4 + 10 + len("XAUUSDT")
        for i in (start+56, start+58, start+59, start+83, first-1):
            with self.subTest(offset=i):
                d = bytearray(raw)
                d[i] ^= 1
                path.write_bytes(d)
                with self.assertRaises(ValueError):
                    journal(root)
        path.write_bytes(raw[:-1])
        with self.assertRaises(ValueError):
            journal(root)

    def test_no_fee_no_net(self):
        src = [json.loads(line) for line in NATIVE.read_text().splitlines()]
        del src[-1]["fee"]
        path = self.root/"frames"
        path.write_text("\n".join(map(json.dumps, src)))
        run = journal(self.replay(path))
        self.assertIsNone(run["stats"]["net"])
        self.assertEqual(run["rows"]["issues"][0]["status"], "缺费用")
        self.assertFalse(run["rows"]["pairs"])

    def test_http_serves_only_index_after_source_removed(self):
        path = self.replay()
        idx = Ledger(journal(path))
        path.rename(self.root/"archived")
        with self.assertRaises(ValueError):
            server([idx, idx], 0)
        with server([idx], 0) as httpd:
            t = threading.Thread(target=httpd.serve_forever, daemon=True)
            t.start()
            try:
                for method, route, expected in [
                    ("GET", "/", 200), ("GET", "/api/runs", 200), ("GET", "/api/rows?run=0&tab=fills", 200),
                    ("GET", "/api/rows?run=-1&tab=fills", 400), ("GET", "/../manifest.json", 404),
                    ("POST", "/api/rows", 501), ("GET", "/api/rows?run=0&tab=pairs&page=-1", 400)]:
                    c = http.client.HTTPConnection("127.0.0.1", httpd.server_port, timeout=3)
                    c.request(method, route)
                    resp = c.getresponse()
                    self.assertEqual(resp.status, expected)
                    if route.endswith("tab=fills") and expected == 200:
                        self.assertEqual(json.loads(resp.read())["total"], 5)
                    c.close()
            finally:
                httpd.shutdown()
                t.join()


class Parquet(Temp):
    def setUp(self):
        super().setUp()
        common = dict(trading_venue="GateFutures", symbol="XAUUSDT",
                      client_order_id=9007199254740995, price=3000.0, side="BUY")
        self.t = [dict(common, key=str(k), order_id=51, cumulative_filled_quantity=q, symbol="XAU_USDT")
                  for k, q in enumerate([4., 10., 10.])]
        self.u = [dict(common, key=str(k), update_ts=1710000000000000+k, amount_update=q, fill_liquidity="maker",
                       from_key_hex="") for k, q in enumerate([.2, .3, 0.])]
        self.map = self.root/"quantity_map.json"
        self.map.write_text(json.dumps({"GateFutures:XAU_USDT": {"symbol": "XAUUSDT", "base_per_trade_unit": .05}}))

    def build(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        for name, rows in (("trade_updates", self.t), ("uniform_orders", self.u)):
            pq.write_table(pa.Table.from_pylist(rows), self.root/(name+".parquet"))
        return export(self.root, "fixture")

    def test_cumulative_vs_incremental(self):
        self.u.append(self.u[0])
        run = self.build()
        self.assertEqual(run["stats"]["verified"], 1)
        self.assertNotIn("net", run["stats"])
        idx = Ledger(run)
        r = json.loads(idx.query(dict(tab="fills", id=0)))
        self.assertEqual(len(r["parts"]), 2)
        self.assertEqual(r["base"], "0.5")
        self.assertEqual(r["order"], "9007199254740995")

    def test_conflicting_key_rejected(self):
        self.u.append(dict(self.u[0], price=1))
        with self.assertRaisesRegex(ValueError, "storage key"):
            self.build()

    def test_cumulative_mismatch(self):
        self.u[0]["amount_update"] = .1
        run = self.build()
        self.assertEqual(run["stats"]["verified"], 0)
        self.assertEqual(run["rows"]["issues"][0]["status"], "两侧数量不符")

    def test_missing_mapping_not_silently_one(self):
        self.map.unlink()
        self.assertEqual(self.build()["stats"]["verified"], 0)

    def test_do_not_mix_venues_or_sides(self):
        for key, value in (("side", "SELL"), ("trading_venue", "BitgetFutures")):
            before = self.u[0][key]
            self.u[0][key] = value
            run = self.build()
            self.assertEqual(len(run["rows"]["issues"]), 2)
            self.u[0][key] = before

    def test_do_not_treat_unmatched_as_trade(self):
        self.build()
        (self.root/"trade_updates.parquet").rename(self.root/"trade_updates_unmatched.parquet")
        with self.assertRaisesRegex(ValueError, "full trade"):
            export(self.root, "unmatched")
