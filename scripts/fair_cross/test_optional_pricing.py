"""合成行情和盘前配置。测试只读文件回放，不接触交易 IPC。"""
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from pricing_example import DAY, generate
from trial_plan import pricing_inputs


class OptionalPricing(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name) / "data"
        generate(self.root, True)
        self.symbols = self.read("symbols.json")
        self.plan = [{"asset": "A", "id": 0, "peers": [["B", 1]]}]
        self.write("baselines.json", {"A": self.read("baseline.json")})

    def read(self, name):
        return json.loads((self.root / name).read_bytes())

    def write(self, name, data):
        (self.root / name).write_text(json.dumps(data))

    def inputs(self, **opts):
        return pricing_inputs(DAY, self.symbols, self.plan, 1, **opts)

    def test_bybit_enabled_only_with_mapping_and_shared_pricing(self):
        self.symbols["assets"][0]["bybit"] = "AUSDT"
        cfg, _ = self.inputs()
        self.assertTrue(cfg["shared_price"] and cfg["bybit_reference"])
        self.assertFalse(self.inputs(bybit=False)[0]["bybit_reference"])
        self.assertNotIn("bybit_reference", self.inputs(shared_price=False)[0])
        del self.symbols["assets"][0]["bybit"]
        self.assertFalse(self.inputs()[0]["bybit_reference"])

    def test_shared_price_ledger_checks_weights_and_price(self):
        import math
        from pair_ledger import signal
        from test_pair_ledger import sample
        session, rows, _ = sample()
        row = next(r for r in rows if r.get("event") == "intent")
        shared = dict(weights=[.2]*5, normalized_bp=[0., 1., 2., 0., 2.],
                      trend_bp=[0.]*5, error_bp=[0.]*5, width_bp=[1.]*5,
                      prior_ratio=[1.]*5, age_us=[5]*5, center=100*math.exp(1e-4),
                      fair=100*math.exp(1e-4), adjustment_bp=1e4*math.expm1(1e-4))
        row["evidence"]["price"] = dict(bn=dict(bid=99., ask=101.), shared=shared,
                                        fair_price_100ms=dict(online_bp=0.))
        rec = signal(row, session)
        self.assertEqual(rec["bybit_weight"], .2)
        self.assertEqual(rec["bitget_normalized_bp"], 1.)
        self.assertEqual(rec["shared_center"], shared["center"])
        shared["weights"][2] += .1
        with self.assertRaises(ValueError):
            signal(row, session)
        shared["weights"][2] -= .1
        shared["fair"] += .01
        with self.assertRaises(ValueError):
            signal(row, session)

    def test_signed_overlay_attribution(self):
        from pair_ledger import signal
        from test_pair_ledger import sample
        session, rows, _ = sample()
        for row in rows:
            if row.get("event") != "intent" or row["intent"]["key"]["venue"] == 2:
                continue
            self.assertNotIn("sip_bp", signal(row, session))
            row["evidence"]["price"] = {"bitget": {"decision_fair": [
                dict(sources=3, labels=300, weights=[1.,1.], spot_bp=.2, us_bp=i*.1, fair=100.)
                for i in [1,-1]]}}
            rec = signal(row, session)
            self.assertEqual(rec["sip_bp"], .1*rec["side"])
            self.assertEqual(rec["spot_bp"], .2)

    def test_priority_no_implicit_symbol_or_fallback(self):
        self.symbols["assets"][0]["spot"].append("OTHER")
        self.plan.append({"asset": "B", "id": 1, "peers": []})
        cfg, extra = self.inputs()
        self.assertEqual(cfg["targets"], [{"asset": "A", "spot": {"symbol": "ASPOT", "scale": 1.}},
                                          {"asset": "B"}])
        self.assertFalse(extra)
        self.assertNotIn("us", cfg)
        self.assertEqual(cfg["spot_min_periods"], 1)
        disabled, _ = self.inputs(spot=False)
        self.assertNotIn("spot_min_periods", disabled)
        self.assertNotIn("spot", disabled["targets"][0])
        self.plan[1]["id"] = 0
        with self.assertRaises(ValueError):
            self.inputs()

    def test_sip_requires_matching_release_and_past_baseline(self):
        cfg, files = self.inputs(sip_bundle=self.root)
        self.assertEqual(set(cfg["us"].values()), set(files))
        self.assertTrue(cfg["online"])
        self.assertNotIn("baseline", cfg["targets"][0])
        with self.assertRaises(ValueError):
            self.plan[0]["peers"] = []
            self.inputs(sip_bundle=self.root)
        self.plan[0]["peers"] = [["B", 1]]
        self.write("baselines.json", {})
        with self.assertRaises(ValueError):
            self.inputs(sip_bundle=self.root)
        self.write("baselines.json", {"A": self.read("baseline.json")})
        self.write("us.json", dict(self.read("us.json"), trained_through=DAY))
        with self.assertRaises(ValueError):
            self.inputs(sip_bundle=self.root)

    @unittest.skipUnless(os.getenv("FAIR_CROSS_BIN"), "requires fair_cross binary")
    def test_online_both_sources_and_dropouts(self):
        # 同一份输入比较开关。用 50ms 一档的合成行情越过两个 256 样本门槛。
        initial = [json.loads(line) for line in (self.root/"events.jsonl").read_text().splitlines()]
        block = [r for r in initial if r.get("update_id") == 2 or
                 (r["stream"] == "sip" and r["seq"] == 1)]
        seq = dict(bn=0, cross=0, sip=0)
        with (self.root/"sim.jsonl").open("w") as out:
            def emit(item):
                k = "sip" if item["stream"] == "sip" else ("bn" if item["venue"] < 2 else "cross")
                item["seq"] = seq[k]
                seq[k] += 1
                out.write(json.dumps(item)+"\n")
            emit(next(r for r in initial if r.get("kind")==2))
            for i in range(1150):
                for source in block:
                    r = dict(source)
                    if i >= 1100 and (r.get("venue") == 1 or r["stream"] == "sip"):
                        continue
                    d = (i-1)*50_000
                    r["visible_us"] += d
                    if r["stream"] == "sip":
                        r["sip_ns"] += d*1000
                    else:
                        r["update_id"] = i+1
                        r["send_us"] += d
                        if r["match_us"]:
                            r["match_us"] += d
                        if r["symbol"] == "AUSDT":
                            r["bid"] += (i % 15)*.002
                            r["ask"] += (i % 15)*.002
                    emit(r)
        def run(spot, sip):
            cfg, extra = self.inputs(shared_price=False, spot=spot, sip_bundle=self.root if sip else None)
            bars = self.read("config.json")["targets"][0]["bars"]
            cfg["targets"][0]["bars"] = [b for b in bars if b["end_us"] == bars[-1]["end_us"]
                                          and (spot or b["venue"] != "spot")]
            self.write("online.json", cfg)
            for name, content in extra.items():
                self.write(name, content)
            p = subprocess.run([os.environ["FAIR_CROSS_BIN"],"--pricing",self.root/"online.json",
                                "--events",self.root/"sim.jsonl"], check=True, capture_output=True)
            rows = [json.loads(line) for line in p.stdout.splitlines()]
            self.assertEqual(sum(q["close"]=="binance" for q in rows),1150)
            self.assertEqual(sum(q["close"]=="spot" for q in rows),1100 if spot else 0)
            self.assertTrue(all(q["visible_us"]==q["price"]["decision_us"] for q in rows))
            values = [r["price"] for r in rows if r["close"]=="gate"]
            self.assertEqual(len(values),1150)
            return values, json.loads(p.stderr)["optional_pricing"]
        base, _ = run(False, False)
        for spot, sip in [(True, False), (False, True), (True, True)]:
            with self.subTest(spot=spot, sip=sip):
                rows, counters = run(spot, sip)
                self.assertEqual([r["fair_price_100ms"] for r in base], [r["fair_price_100ms"] for r in rows])
                self.assertEqual(counters["spot_nonzero"] > 0, spot)
                self.assertEqual(counters["sip_nonzero"] > 0, sip)
                self.assertNotIn("decision_fair", rows[-1]["gate"])
                leg = rows[1050]["gate"]
                for ref in leg["decision_fair"]:
                    self.assertEqual(ref["sources"], int(spot)+2*int(sip))
                    self.assertGreaterEqual(ref["labels"], 256)
                    self.assertIsNotNone(ref["weights"])

    def test_discovery_selection_and_release_cutoff(self):
        from datetime import date, timedelta
        from decision_plan import stamp
        day = date.fromisoformat(DAY)
        self.symbols["assets"][0]["kind"] = "ETF"
        self.symbols["assets"][1]["kind"] = "COMMODITY"
        self.plan.append({"asset":"B", "id":1, "peers":[]})
        cfg, extra = self.inputs()
        self.assertEqual(cfg["discovery"], {"assets":["A"], "open_us":stamp(day)+48_600_000_000})
        self.assertFalse(extra)
        self.assertNotIn("discovery", self.inputs(discovery=False)[0])
        model = dict(day=DAY, history=[(day-timedelta(days=i)).isoformat() for i in range(16,6,-1)],
                     columns=["f"]*27, bitget={"symbols":{"A":{}}}, gate={"symbols":{}})
        path = self.root/"release.json"
        self.write("release.json", model)
        cfg, extra = self.inputs(discovery_release=path)
        self.assertEqual(extra[cfg["discovery"]["release"]], model)
        cfg, extra = self.inputs(discovery_release=path, sip_bundle=self.root)
        self.assertEqual(set(extra), {*cfg["us"].values(), cfg["discovery"]["release"]})
        with self.assertRaises(ValueError):
            self.inputs(discovery_release=path, discovery=False)
        for last in [6,14]:
            self.write("release.json",dict(model,history=[(day-timedelta(days=i)).isoformat()
                                                          for i in range(last+9,last-1,-1)]))
            with self.assertRaises(ValueError):
                self.inputs(discovery_release=path)

    def test_discovery_ledger_side_and_late_columns(self):
        import csv
        from attribution import ACTIONS, KEY, REASONS, unpack
        from pair_ledger import signal, save
        from test_pair_ledger import sample
        session, rows, _ = sample()
        old = signal(rows[0], session)
        head = dict(worse_bp=[4.,-1.], reference_bp=[1.,-1.], common_bp=[1.,0.],
                    venue_bp=[.5,0.], flow_bp=[1.5,0.], validated=[True,False], prior_checks=320)
        data = []
        for r in rows:
            if r.get("event") != "intent" or r["intent"]["key"]["venue"] != 0:
                continue
            r["evidence"]["price"] = {"discovery": dict(at_us=455, pairs=[
                dict(minute=dict(bn_closer=.62), rx_100ms=head),None])}
            if not data:
                key=list(KEY.unpack(bytes.fromhex(r["from_key"])))
                reason=list(REASONS).index("maker_value")
                key[1], key[12], key[14]=ACTIONS.index("cancel"), reason, 1<<reason
                raw=KEY.pack(*key)
                r["from_key"]=raw.hex()
                r["intent"]["key"]=unpack(raw)
                r["intent"]["signals"]={"maker":dict(discovery_applied=True, edge_bp=-.2,
                                            discovery_penalty_bp=1., waiting={"worse_bp":4.})}
            data.append(signal(r,session))
        self.assertEqual([d["rx_100ms_worse_bp"] for d in data],[4.,-1.])
        self.assertIn("对冲报价",data[0]["risk_detail"])
        save({"signals":[old,*data],"cycles":[]},self.root)
        with (self.root/"signals.csv").open() as f:
            out=list(csv.DictReader(f))
        self.assertEqual(out[0]["discovery_bn_closer"],"")
        self.assertEqual(out[1]["maker_wait_worse_bp"], "4.0")
        self.assertEqual(out[2]["rx_100ms_worse_bp"], "-1.0")
