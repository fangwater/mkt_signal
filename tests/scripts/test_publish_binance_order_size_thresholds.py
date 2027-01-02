import csv
import json
import importlib.util
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import publish_binance_order_size_thresholds as publish


class PublicationTests(unittest.TestCase):
    def test_replace_requires_current_month_both_markets_and_heartbeat(self):
        meta = {"apply_month": "2026-10"}
        tables = {v: {"BTCUSDT": "unused"} for v in publish.BINANCE_MARKETS}
        publish.validate_publication(tables, meta, "replace", "2026-10")
        with self.assertRaisesRegex(ValueError, "current UTC month"):
            publish.validate_publication(tables, meta, "replace", "2026-11")
        with self.assertRaisesRegex(ValueError, "matching cash/futures"):
            publish.validate_publication({"binance-futures": tables["binance-futures"]}, meta, "replace", "2026-10")
        with self.assertRaisesRegex(ValueError, "heartbeat"):
            publish.validate_publication({v: {"ETHUSDT": "unused"} for v in tables}, meta, "replace", "2026-10")

    def test_csv_rejects_incomplete_duplicate_and_wrong_month_rows(self):
        row = dict(exchange="binance", symbol="BTCUSDT", source_month="2026-09",
                   apply_month="2026-10", medium_quantile="0.5", large_quantile="0.9",
                   medium_notional_threshold="12.34", large_notional_threshold="567.89",
                   sample_count="100000", nonempty_hours="720", unit="USDT")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "thresholds.csv"

            def write(rows):
                with path.open("w") as handle:
                    writer = csv.DictWriter(handle, fieldnames=list(row))
                    writer.writeheader()
                    writer.writerows(rows)

            write([row])
            tables, meta = publish.load_csv(path)
            self.assertEqual(set(tables), {"binance-margin"})
            self.assertEqual(json.loads(tables["binance-margin"]["BTCUSDT"]),
                             {"medium_notional_threshold": 12.34, "large_notional_threshold": 567.89})
            for patch in [{"nonempty_hours": "719"}, {"apply_month": "2026-09"},
                          {"large_notional_threshold": "nan"}, {"medium_notional_threshold": "0"},
                          {"medium_notional_threshold": "600"}, {"medium_quantile": "0.2"}, {"unit":"price_x_contracts"}]:
                with self.subTest(patch=patch):
                    write([{**row, **patch}])
                    with self.assertRaises(ValueError):
                        publish.load_csv(path)
            write([row, row])
            with self.assertRaisesRegex(ValueError, "duplicate"):
                publish.load_csv(path)

    def before(self):
        keys = publish.managed_keys(["binance-futures"])
        result = {k: {"type": "none", "values": {}, "pttl": -2} for k in keys}
        old = {"BTCUSDT": publish.encode({"medium_notional_threshold": 10, "large_notional_threshold": 20}),
               "OLDUSDT": publish.encode({"medium_notional_threshold": 1, "large_notional_threshold": 2})}
        for key in keys:
            if key.endswith("amount-thresholds"):
                result[key]["values"] = old.copy()
            elif "factor-plan" in key:
                result[key]["values"] = {s: '{"factors":["baseline_047"]}' for s in old}
        return result

    def test_okex_csv_uses_native_swap_symbols_and_scoped_backfill(self):
        row = dict(exchange="okex-swap", symbol="DOGEUSDT", source_month="2026-10", apply_month="2026-11",
                   medium_quantile="0.5", large_quantile="0.9", medium_notional_threshold="15", large_notional_threshold="250",
                   sample_count="100000", nonempty_hours="744", unit="price_x_contracts")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/"thresholds.csv"
            with path.open("w") as handle:
                writer=csv.DictWriter(handle,fieldnames=list(row))
                writer.writeheader();writer.writerow(row)
            tables, meta=publish.load_csv(path)
        self.assertEqual(set(tables),{"okex-futures"})
        self.assertEqual(set(tables["okex-futures"]),{"DOGE-USDT-SWAP"})
        publish.validate_publication(tables,meta,"backfill","2026-11")
        with self.assertRaisesRegex(ValueError,"matching cash/futures"):
            publish.validate_publication(tables,meta,"replace","2026-11")

    def test_replace_uses_one_threshold_table_and_keeps_factor_plans_independent(self):
        fresh = publish.encode({"medium_notional_threshold": 12, "large_notional_threshold": 30})
        incoming = {"binance-futures": {"BTCUSDT": fresh, "NEWUSDT": fresh}}
        meta = {"source_month": "2026-09", "apply_month": "2026-10", "csv_sha256": "new"}
        after = publish.build_replacement(incoming, meta, self.before(), "replace")
        main = "binance-futures:amount-thresholds"
        self.assertEqual(after[main], incoming["binance-futures"])
        self.assertNotIn(main + "-1m", after)
        self.assertNotIn(main + "-1m:meta", after)
        self.assertEqual(set(after["binance-futures:factor-plan"]), {"BTCUSDT"})
        self.assertEqual(set(after["binance-futures:factor-plan-1m"]), {"BTCUSDT"})
        self.assertEqual(after[main + ":meta"]["source_month"], "2026-09")

    def test_backfill_preserves_values_and_rejects_overwrites_and_mixed_months(self):
        before = self.before()
        main = "binance-futures:amount-thresholds"
        incoming = {"binance-futures": {"NEWUSDT": before[main]["values"]["BTCUSDT"]}}
        meta = {"source_month": "2026-09", "apply_month": "2026-10", "csv_sha256": "new"}
        with self.assertRaisesRegex(ValueError, "matching recorded"):
            publish.build_replacement(incoming, meta, before, "backfill")
        before[main + ":meta"]["values"] = {**meta, "csv_sha256_history": '["first"]', "unit":"USDT"}
        after = publish.build_replacement(incoming, meta, before, "backfill")
        self.assertEqual(len(after[main]), 3)
        self.assertEqual(after[main]["BTCUSDT"], before[main]["values"]["BTCUSDT"])
        self.assertEqual(json.loads(after[main + ":meta"]["csv_sha256_history"]), ["first", "new"])
        incoming["binance-futures"]["BTCUSDT"] = before[main]["values"]["OLDUSDT"]
        with self.assertRaisesRegex(ValueError, "cannot overwrite"):
            publish.build_replacement(incoming, meta, before, "backfill")

    def test_carry_relabels_the_month_and_only_a_rollover_replaces_it(self):
        before = self.before()
        main = "binance-futures:amount-thresholds"
        with self.assertRaisesRegex(ValueError, "nothing valid"):
            publish.build_replacement({"binance-futures": {}}, publish.carry_provenance("2027-01"), before, "carry")
        before[main + ":meta"]["values"] = {"source_month": "2026-11", "apply_month": "2026-12",
                                            "unit": "USDT", "csv_sha256": "old", "csv_sha256_history": '["old"]'}
        original = json.loads(json.dumps(before))
        carry = lambda month: publish.build_replacement(
            {"binance-futures": {}}, publish.carry_provenance(month), before, "carry")
        after = carry("2027-01")
        self.assertEqual(before, original)
        self.assertEqual(after[main], before[main]["values"])
        meta = after[main + ":meta"]
        self.assertEqual((meta["source_month"], meta["apply_month"], meta["carried_from"]),
                         ("2026-12", "2027-01", "2026-12"))
        for key, value in after.items():
            before[key]["values"] = value
        self.assertEqual(carry("2027-01"), after)
        self.assertEqual(carry("2027-02")[main + ":meta"]["carried_from"], "2026-12")
        with self.assertRaisesRegex(ValueError, "in the future"):
            carry("2026-12")
        fresh = publish.encode({"medium_notional_threshold": 12, "large_notional_threshold": 30})
        incoming = {"binance-futures": {symbol: fresh for symbol in after[main]}}
        real = {"source_month": "2026-12", "apply_month": "2027-01", "csv_sha256": "new"}
        for mode in ("backfill", "correct"):
            with self.assertRaisesRegex(ValueError, "only be replaced by a rollover"):
                publish.build_replacement(incoming, real, before, mode)
        rolled = publish.build_replacement(incoming, real, before, "rollover")
        self.assertEqual(rolled[main], incoming["binance-futures"])
        self.assertNotIn("carried_from", rolled[main + ":meta"])


@unittest.skipUnless(shutil.which("redis-server") and importlib.util.find_spec("redis"),
                     "requires redis-server and redis-py; uses an isolated temporary Unix socket")
class RedisTransactionTests(unittest.TestCase):
    def setUp(self):
        import redis
        self.temp = tempfile.TemporaryDirectory(prefix="order-size-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        socket = self.root / "redis.sock"
        process = subprocess.Popen(["redis-server", "--port", "0", "--unixsocket", str(socket),
                                    "--save", "", "--appendonly", "no", "--dir", str(self.root)],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        def stop():
            process.terminate()
            process.wait(timeout=5)

        self.addCleanup(stop)
        self.client = redis.Redis(unix_socket_path=str(socket), decode_responses=True)
        for _ in range(100):
            try:
                self.client.ping()
                break
            except redis.ConnectionError:
                time.sleep(0.02)
        else:
            self.fail("temporary Redis failed to start")
        self.before = PublicationTests().before()
        for key, snapshot in self.before.items():
            if snapshot["values"]:
                self.client.hset(key, mapping=snapshot["values"])
        self.main = "binance-futures:amount-thresholds"
        fresh = publish.encode({"medium_notional_threshold": 12, "large_notional_threshold": 30})
        self.tables = {"binance-futures": {"BTCUSDT": fresh, "NEWUSDT": fresh}}
        self.meta = {"source_month": "2026-09", "apply_month": "2026-10", "csv_sha256": "new"}

    def test_dry_run_then_atomic_publish_and_complete_backup(self):
        keys = publish.managed_keys(self.tables)
        before = publish.snapshot(self.client, keys)
        report = publish.publish(self.client, self.tables, self.meta, "replace", False, None)
        self.assertFalse(report["execute"])
        self.assertEqual(publish.snapshot(self.client, keys), before)
        backup = self.root / "before.json"
        report = publish.publish(self.client, self.tables, self.meta, "replace", True, backup)
        self.assertTrue(report["verified"])
        self.assertEqual(json.loads(backup.read_text())["before"], before)
        self.assertEqual(self.client.hgetall(self.main), self.tables["binance-futures"])
        self.assertFalse(self.client.exists(self.main + "-1m"))
        self.assertEqual(set(self.client.hgetall("binance-futures:factor-plan")), {"BTCUSDT"})
        with self.assertRaises(FileExistsError):
            publish.publish(self.client, self.tables, self.meta, "replace", True, backup)

    def test_concurrent_change_aborts_all_replacements(self):
        import redis
        original = publish.build_replacement

        def conflict(*args):
            result = original(*args)
            self.client.hset(self.main, "CONCURRENTUSDT", self.tables["binance-futures"]["BTCUSDT"])
            return result

        with patch.object(publish, "build_replacement", side_effect=conflict):
            with self.assertRaises(redis.WatchError):
                publish.publish(self.client, self.tables, self.meta, "replace", True, self.root / "before.json")
        self.assertTrue(self.client.hexists(self.main, "OLDUSDT"))
        self.assertTrue(self.client.hexists(self.main, "CONCURRENTUSDT"))
        self.assertFalse(self.client.hexists(self.main, "NEWUSDT"))
        self.assertFalse(self.client.exists(self.main + ":meta"))

    def test_okex_backfill_preserves_other_markets_and_all_factor_plans(self):
        venue="okex-futures"
        main=venue+":amount-thresholds"
        plan=venue+":factor-plan"
        untouched={"UNRELATED-USDT-SWAP":'{"factors":["baseline_047"]}'}
        self.client.hset(plan,mapping=untouched)
        tables={venue:{"DOGE-USDT-SWAP":publish.encode({"medium_notional_threshold":15,"large_notional_threshold":250})}}
        keys=publish.managed_keys(tables)
        before=publish.snapshot(self.client,keys)
        other=publish.snapshot(self.client,publish.managed_keys(["binance-futures"]))
        publish.publish(self.client,tables,self.meta,"backfill",False,None)
        self.assertEqual(publish.snapshot(self.client,keys),before)
        result=publish.publish(self.client,tables,self.meta,"backfill",True,self.root/"okex-before.json")
        self.assertTrue(result["verified"])
        self.assertEqual(self.client.hgetall(main),tables[venue])
        self.assertEqual(self.client.hgetall(plan),untouched)
        self.assertEqual(publish.snapshot(self.client,publish.managed_keys(["binance-futures"])),other)

    def test_rollover_updates_one_market_without_changing_its_symbol_set_or_plans(self):
        self.client.hset(self.main + ":meta", mapping={
            "source_month": "2026-08", "apply_month": "2026-09", "unit": "USDT",
        })
        current = self.client.hgetall(self.main)
        incoming = {name: self.tables["binance-futures"]["BTCUSDT"] for name in current}
        tables = {"binance-futures": incoming}
        keys = publish.managed_keys(tables)
        before = publish.snapshot(self.client, keys)
        spot_keys = publish.managed_keys(["binance-margin"])
        spot_before = publish.snapshot(self.client, spot_keys)

        with self.assertRaisesRegex(ValueError, "exactly the published symbols"):
            publish.publish(self.client, self.tables, self.meta, "rollover", False, None)
        with self.assertRaisesRegex(ValueError, "advance the published month by one"):
            publish.publish(self.client, tables, dict(self.meta, source_month="2026-10", apply_month="2026-11"),
                            "rollover", False, None)
        publish.publish(self.client, tables, self.meta, "rollover", False, None)
        self.assertEqual(publish.snapshot(self.client, keys), before)

        report = publish.publish(self.client, tables, self.meta, "rollover", True, self.root / "rollover.json")
        self.assertTrue(report["verified"])
        self.assertEqual(self.client.hgetall(self.main), incoming)
        self.assertEqual(self.client.hget(self.main + ":meta", "apply_month"), "2026-10")
        for family in ("factor-plan", "factor-plan-1m"):
            key = f"binance-futures:{family}"
            self.assertEqual(self.client.hgetall(key), before[key]["values"])
        self.assertEqual(publish.snapshot(self.client, spot_keys), spot_before)
        publish.publish(self.client, tables, self.meta, "rollover", False, None)
        incoming["BTCUSDT"] = current["BTCUSDT"]
        with self.assertRaisesRegex(ValueError, "already published month"):
            publish.publish(self.client, tables, self.meta, "rollover", False, None)

    def test_carry_then_rollover_round_trip(self):
        self.client.hset(self.main + ":meta", mapping={
            "source_month": "2026-08", "apply_month": "2026-09", "unit": "USDT", "csv_sha256": "old"})
        values = self.client.hgetall(self.main)
        month = publish.carry_provenance("2026-10")
        report = publish.publish(self.client, {"binance-futures": {}}, month, "carry", True, self.root / "carry.json")
        self.assertTrue(report["verified"])
        self.assertEqual(self.client.hgetall(self.main), values)
        self.assertEqual(self.client.hget(self.main + ":meta", "carried_from"), "2026-09")
        again = publish.publish(self.client, {"binance-futures": {}}, month, "carry", True, self.root / "again.json")
        self.assertTrue(again["unchanged"])
        self.assertFalse((self.root / "again.json").exists())
        tables = {"binance-futures": {name: self.tables["binance-futures"]["BTCUSDT"] for name in values}}
        publish.publish(self.client, tables, self.meta, "rollover", True, self.root / "real.json")
        self.assertEqual(self.client.hgetall(self.main), tables["binance-futures"])
        self.assertFalse(self.client.hexists(self.main + ":meta", "carried_from"))

    def owned_okex(self):
        main="okex-futures:amount-thresholds"
        original={s:publish.encode({"medium_notional_threshold":10,"large_notional_threshold":100})
                  for s in ["DOGE-USDT-SWAP","ETC-USDT-SWAP"]}
        self.client.hset(main,mapping=original)
        self.client.hset(main+":meta",mapping={**self.meta,"csv_sha256":"old","unit":"USDT","csv_sha256_history":'["old"]'})
        keys=publish.managed_keys(["okex-futures"])
        before=publish.snapshot(self.client,keys)
        owned=self.root/"owned.json"
        owned.write_text(json.dumps({"report":{"execute":True},"after":{k:v["values"] for k,v in before.items()}}))
        tables={"okex-futures":{s:publish.encode({"medium_notional_threshold":.01,"large_notional_threshold":.1}) for s in original}}
        return main,owned,before,tables

    def test_correct_requires_exact_owned_publication_and_preserves_audit(self):
        main,owned,before,tables=self.owned_okex()
        keys=publish.managed_keys(tables)
        publish.publish(self.client,tables,self.meta,"correct",False,None,owned)
        self.assertEqual(publish.snapshot(self.client,keys),before)
        backup=self.root/"correct-before.json"
        result=publish.publish(self.client,tables,self.meta,"correct",True,backup,owned)
        self.assertTrue(result["verified"])
        self.assertEqual(self.client.hgetall(main),tables["okex-futures"])
        self.assertEqual(self.client.hget(main+":meta","unit"),"price_x_contracts")
        self.assertEqual(self.client.hget(main+":meta","corrected_from_csv_sha256"),"old")
        self.assertEqual(json.loads(backup.read_text())["before"],before)

    def test_correct_refuses_operator_changes_and_partial_scope(self):
        main,owned,before,tables=self.owned_okex()
        with self.assertRaisesRegex(ValueError,"requires an owned"):
            publish.publish(self.client,tables,self.meta,"correct",False,None)
        with self.assertRaisesRegex(ValueError,"exactly the owned"):
            publish.publish(self.client,{"okex-futures":{"DOGE-USDT-SWAP":tables["okex-futures"]["DOGE-USDT-SWAP"]}},self.meta,"correct",True,self.root/"partial.json",owned)
        value=publish.encode({"medium_notional_threshold":33,"large_notional_threshold":44})
        self.client.hset(main,"DOGE-USDT-SWAP",value)
        with self.assertRaisesRegex(ValueError,"changed since"):
            publish.publish(self.client,tables,self.meta,"correct",True,self.root/"operator.json",owned)
        self.assertEqual(self.client.hget(main,"DOGE-USDT-SWAP"),value)
        self.assertFalse((self.root/"operator.json").exists())


if __name__ == "__main__":
    unittest.main()
