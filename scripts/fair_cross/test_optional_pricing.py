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

    def test_spectrum_requires_explicit_trial_switches(self):
        from unittest.mock import patch
        import trial_plan

        self.symbols["assets"][0]["kind"] = "ETF"
        self.write("symbols.json", self.symbols)
        self.write("specs.json", {})
        self.write("fees.json", {})
        self.write("models.json", dict(train_end="2026-09-29"))
        self.write("prior.json", dict(day=DAY, apply_discovery=True, apply_spectrum=True))

        def run(folder, *flags, decisions=True, models=True):
            dest = self.root / folder
            args = ["trial_plan.py", "--day", DAY, "--output", str(dest), *flags]
            for name in ("symbols", "fees", "specs"):
                args.extend(["--" + name, str(self.root / (name + ".json"))])
            if decisions:
                args.extend(["--decision-plan", str(self.root / "prior.json")])
            if models:
                args.extend(["--execution-models", str(self.root / "models.json")])
            with patch("sys.argv", args), patch("trial_plan.os.umask"), patch("builtins.print"), \
                    patch("trial_plan.prepare", return_value=dict(mapping=self.plan)):
                trial_plan.main()
            return json.loads((dest / "decision-plan.json").read_bytes())

        base = ("--apply-execution-models", "--apply-discovery")
        self.assertFalse(run("default")["apply_spectrum"])
        self.assertFalse(run("discovery", *base)["apply_spectrum"])
        p = run("both", *base, "--apply-spectrum")
        self.assertTrue(p["apply_spectrum"] and p["apply_discovery"])
        self.assertFalse(self.read("both/session.json").get("execute", False))
        for label, flags, options in (
            ("implicit", base[:1], {}),
            ("shadow", base[1:], {}),
            ("no_equity", (*base, "--no-discovery"), {}),
            ("no_table", base, dict(decisions=False)),
            ("no_models", base, dict(models=False)),
        ):
            with self.subTest(label=label), self.assertRaises(ValueError):
                run(label, *flags, "--apply-spectrum", **options)
            self.assertFalse((self.root / label).exists())

    def test_spectral_ledger_horizons_and_side(self):
        import csv
        from pair_ledger import signal, save
        from test_pair_ledger import sample

        session, rows, _ = sample()
        old = signal(rows[0], session)
        head = dict(worse_bp=[3., -1.], reference_bp=[1., -1.], common_bp=[1., 0.],
                    venue_bp=[.5, 0.], flow_bp=[.5, 0.], validated=[True, False], prior_checks=620)
        short = dict(labels=410, prior_checks=300, energy_worse_bp=[1., 2.],
                     full_worse_bp=[1.5, 2.5], validated=[False, True])
        long = dict(labels=430, prior_checks=320, energy_worse_bp=[3., 4.],
                    full_worse_bp=[3.5, 4.5], validated=[True, False])
        view = dict(rx_16ms=dict(head, spectral=short), rx_100ms=dict(head, spectral=long))
        features = [1.5, -.25, .3, .4, .25, 0., -.1, .01]
        data = []
        for r in (rows[0], rows[6]):
            r["evidence"]["price"] = {"discovery": dict(at_us=455, spectrum=features, pairs=[view, None])}
            data.append(signal(r, session))
        self.assertEqual(data[0]["binance_spectrum_33ms_net"], -.25)
        self.assertEqual(data[0]["binance_spectrum_50ms_power"], .25)
        self.assertEqual(data[0]["binance_spectrum_53ms_imag"], -.1)
        self.assertEqual([x["rx_16ms_spectral_energy_worse_bp"] for x in data], [1., 2.])
        self.assertEqual([x["rx_100ms_spectral_full_worse_bp"] for x in data], [3.5, 4.5])
        self.assertEqual([x["rx_16ms_spectral_validated"] for x in data], [False, True])
        self.assertEqual(data[1]["rx_100ms_spectral_prior_checks"], 320)
        self.assertEqual(data[1]["rx_100ms_spectral_labels"], 430)
        hedge = dict(prior_checks=320, energy_worse_bp=3., full_worse_bp=3.5, validated=True)
        rows[3]["intent"]["hedge_review"] = dict(waiting=dict(spectral=hedge))
        rx = signal(rows[3], session)
        self.assertEqual(rx["hedge_wait_spectral_full_worse_bp"], 3.5)
        self.assertNotIn("hedge_wait_spectral", rx)
        save({"signals": [old, *data, rx], "cycles": []}, self.root)
        with (self.root / "signals.csv").open() as f:
            out = list(csv.DictReader(f))
        self.assertEqual(out[0]["rx_16ms_spectral_validated"], "")
        self.assertEqual(out[2]["rx_100ms_spectral_energy_worse_bp"], "4.0")
        features[-1] = .02
        with self.assertRaisesRegex(ValueError, "spectral power"):
            signal(rows[0], session)
        features[-1] = .01
        long["full_worse_bp"] = [3.5]
        with self.assertRaisesRegex(ValueError, "spectral directions"):
            signal(rows[0], session)

    def test_localized_features_and_independent_confirmations(self):
        import csv
        from pair_ledger import signal, save
        from test_pair_ledger import sample

        session, rows, _ = sample()
        local = dict(short_50=[.3, .4, .25], short_53=[0., -.2, .04], power_delta=-.10,
                     haar_energy=-.6, haar_flow=.4, bid_retreat=.9, ask_retreat=.1)
        view = dict(regime="fading", venue_move_bp=-1.2, confirmation="venue")
        snapshot = dict(at_us=455, localized=local, us_move_bp=None, pairs=[view, None],
                        binance=dict(rotation=-1))
        rows[0]["evidence"]["price"] = dict(discovery=snapshot)
        proxy = signal(rows[0], session)
        self.assertFalse(proxy["discovery_us_available"])
        self.assertIsNone(proxy["discovery_us_move_bp"])
        self.assertEqual(proxy["discovery_venue_move_bp"], -1.2)
        self.assertEqual(proxy["discovery_confirmation"], "venue")
        self.assertEqual(proxy["discovery_regime"], "fading")
        self.assertEqual(proxy["binance_localized_50ms_power"], .25)
        self.assertEqual(proxy["binance_localized_53ms_imag"], -.2)
        for name in ("power_delta", "haar_energy", "haar_flow", "bid_retreat", "ask_retreat"):
            self.assertEqual(proxy["binance_localized_" + name], local[name])
        view.update(regime="onset", confirmation="us")
        local.update(power_delta=.10, haar_energy=.6)
        with self.assertRaisesRegex(ValueError, "missing US confirmation"):
            signal(rows[0], session)
        snapshot["us_move_bp"] = -1.8
        us = signal(rows[0], session)
        self.assertEqual(us["discovery_us_move_bp"], -1.8)
        self.assertEqual(us["discovery_venue_move_bp"], -1.2)
        self.assertEqual(us["discovery_confirmation"], "us")
        snapshot["us_move_bp"] = 0.
        local.update(power_delta=.05, haar_energy=.3)
        view.update(regime="quiet", confirmation="none")
        flat = signal(rows[0], session)
        self.assertTrue(flat["discovery_us_available"])
        save(dict(signals=[proxy, us, flat], cycles=[]), self.root)
        with (self.root / "signals.csv").open() as f:
            self.assertEqual([x["discovery_us_move_bp"] for x in csv.DictReader(f)], ["", "-1.8", "0.0"])
        view["confirmation"] = "venue"
        with self.assertRaisesRegex(ValueError, "invalid venue confirmation"):
            signal(rows[0], session)
        view["confirmation"] = "us"
        with self.assertRaisesRegex(ValueError, "direction mismatch"):
            signal(rows[0], session)
        view["confirmation"] = "none"
        for obj, key, value in ((view, "confirmation", "proxy"), (view, "regime", "invalid"),
                                (local, "short_53", [0., .2, .2]), (local, "bid_retreat", 1.1),
                                (local, "haar_energy", float("nan"))):
            with self.subTest(field=key):
                prev, obj[key] = obj[key], value
                with self.assertRaises(ValueError):
                    signal(rows[0], session)
                obj[key] = prev

    def spectrum_case(self):
        from attribution import ACTIONS, KEY, REASONS, unpack
        from test_pair_ledger import sample

        session, rows, _ = sample()
        r = rows[0]
        key = list(KEY.unpack(bytes.fromhex(r["from_key"])))
        reason = list(REASONS).index("maker_value")
        key[1], key[12], key[14] = ACTIONS.index("cancel"), reason, 1 << reason
        raw = KEY.pack(*key)
        r["from_key"] = raw.hex()
        r["intent"]["key"] = unpack(raw)
        head = dict(worse_bp=[3., -1.], reference_bp=[1., -1.], common_bp=[1., 0.],
                    venue_bp=[.5, 0.], flow_bp=[.5, 0.], validated=[True, False], prior_checks=520)
        spec = dict(labels=410, prior_checks=300, energy_worse_bp=[3.25, 2.],
                    full_worse_bp=[4., 2.5], validated=[True, False])
        view = dict(rx_100ms=dict(head, spectral=spec))
        r["evidence"]["price"] = {"discovery": dict(at_us=455, pairs=[view, None])}
        wait = dict(at_us=455, worse_bp=3., reference_bp=1., shared_cost_bp=.5, validated=True,
                    spectral=dict(prior_checks=300, energy_worse_bp=3.25, full_worse_bp=4., validated=True))
        maker = dict(cell=0, support=500, waiting=wait, joint_bp=0., loss_bp=0.,
                     discovery_applied=True, discovery_penalty_bp=1.5, alternative_value_bp=.25,
                     spectrum_applied=True, spectrum_penalty_bp=1., spectrum_value_bp=-.25,
                     edge_bp=-.5, value_bp=-.25)
        session["plan"]["assets"][0]["contracts"][0]["maker_buffer_bp"] = .5
        r["intent"].update(test=dict(local_bp=3., hedge_bp=2.6, buffer_bp=.6),
                           signals=dict(maker=maker, factors=dict(ivp_bp=.5)))
        return session, rows, maker, view

    def test_localized_projection_and_single_cost(self):
        from pair_ledger import signal

        session, rows, maker, view = self.spectrum_case()
        long = view["rx_100ms"]
        long["localized"] = dict(labels=460, prior_checks=330, energy_worse_bp=[4.5, .1],
                                 full_worse_bp=[5., .3], validated=[True, False])
        view["rx_16ms"] = dict(long, localized=dict(long["localized"], full_worse_bp=[3.7, .2]))
        rows[6]["evidence"]["price"] = rows[0]["evidence"]["price"]
        sell = signal(rows[6], session)
        self.assertEqual(sell["rx_16ms_localized_full_worse_bp"], .2)
        self.assertEqual(sell["rx_100ms_localized_full_worse_bp"], .3)
        self.assertFalse(sell["rx_100ms_localized_validated"])
        wait = maker["waiting"]
        wait.update(local_selected=True, spectral=dict(prior_checks=330, energy_worse_bp=4.5,
                                                        full_worse_bp=5., validated=True))
        maker.update(spectrum_penalty_bp=2., spectrum_value_bp=-.75, edge_bp=-1.5, value_bp=-.75)
        rec = signal(rows[0], session)
        self.assertEqual(rec["rx_100ms_spectral_full_worse_bp"], 4.)
        self.assertEqual(rec["rx_100ms_localized_full_worse_bp"], 5.)
        self.assertEqual(rec["maker_wait_model"], "localized")
        self.assertEqual(rec["maker_wait_spectral_full_worse_bp"], 5.)
        self.assertEqual(rec["maker_applied_penalty_bp"], 3.5)
        self.assertIn("短时频谱", rec["risk_detail"])
        rows[3]["intent"]["hedge_review"] = dict(waiting=wait)
        self.assertEqual(signal(rows[3], session)["hedge_wait_model"], "localized")
        wait["local_selected"] = False
        with self.assertRaisesRegex(ValueError, "side or horizon"):
            signal(rows[0], session)
        wait["local_selected"] = True
        wait["localized"] = wait["spectral"]
        with self.assertRaisesRegex(ValueError, "model selection"):
            signal(rows[0], session)
        del wait["localized"]
        # 即使总边际和估值同时改写，也必须识别长窗 1 bp 与短窗 2 bp 叠扣。
        maker.update(spectrum_penalty_bp=3., spectrum_value_bp=-1.25, edge_bp=-2.5, value_bp=-1.25)
        with self.assertRaisesRegex(ValueError, "counted twice"):
            signal(rows[0], session)

    def test_spectrum_cost_is_incremental_and_shadow_cannot_cancel(self):
        from pair_ledger import signal

        session, rows, maker, _ = self.spectrum_case()
        r, wait = rows[0], maker["waiting"]
        rec = signal(r, session)
        self.assertEqual(rec["maker_wait_model"], "spectral")
        self.assertEqual(rec["maker_reserved_bp"], 1.5)
        self.assertEqual(rec["maker_applied_penalty_bp"], 2.5)
        self.assertEqual(rec["maker_edge_before_spectrum_bp"], .5)
        self.assertEqual(rec["maker_wait_spectral_full_worse_bp"], 4.)
        self.assertIn("频谱增量", rec["risk_detail"])
        maker["support"] = 199
        with self.assertRaisesRegex(ValueError, "unverified spectrum"):
            signal(r, session)
        maker["support"] = 500
        maker["spectrum_penalty_bp"] = 2.5
        with self.assertRaisesRegex(ValueError, "counted twice"):
            signal(r, session)
        maker.update(spectrum_penalty_bp=1., edge_bp=-2.)
        with self.assertRaisesRegex(ValueError, "counted twice"):
            signal(r, session)
        maker.update(spectrum_penalty_bp=1., spectrum_applied=False, edge_bp=.5, value_bp=.25)
        rec = signal(r, session)
        self.assertEqual(rec["maker_applied_penalty_bp"], 1.5)
        self.assertIsNone(rec["risk_detail"])
        wait["spectral"]["full_worse_bp"] = 2.5
        with self.assertRaisesRegex(ValueError, "side or horizon"):
            signal(r, session)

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
