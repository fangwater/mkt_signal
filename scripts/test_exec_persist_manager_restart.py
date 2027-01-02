import json, pathlib, tempfile, unittest
import unittest.mock
import exec_persist_manager_restart as m

OK, BN, RX = "okex-futures", "binance-futures", "rapidx"


class Rules(unittest.TestCase):
    def test_classify(self):
        okx = lambda s, f: json.dumps({"code": "0", "data": [{"state": s, "accFillSz": f}]})
        bn = lambda s, f: json.dumps({"status": s, "executedQty": f})
        rx = lambda s, f: json.dumps({"code": 200000, "data": {"orderState": s, "executedQty": f}})
        for venue, st, body, want in [
            (RX, 200, '{"code":401018,"data":null}', "absent"), (RX, 200, rx("CANCELLED", "0"), "zero"),
            (RX, 200, rx("CANCELLED", "2"), "filled"), (RX, 200, rx("NEW", "0"), "open"), (RX, 404, '{"code":401018}', "unknown"),
            (RX, 200, '{"code":400001}', "unknown"), (RX, 200, '{"code":200000,"data":null}', "unknown"),
            (RX, 200, rx("CANCELLED", ""), "unknown"), (RX, 200, "scope mismatch", "unknown"),
            (OK, 200, '{"code":"51603","data":[]}', "absent"), (OK, 200, okx("canceled", "0"), "zero"),
            (OK, 200, okx("canceled", "3"), "filled"), (OK, 200, okx("live", "0"), "open"),
            (OK, 429, '{"code":"50011","data":[]}', "unknown"), (OK, 0, "timeout", "unknown"),
            (BN, 400, '{"code":-2013,"msg":"x"}', "absent"), (BN, 200, bn("CANCELED", "0"), "zero"),
            (BN, 200, bn("FILLED", "1"), "filled"), (BN, 200, bn("NEW", "0.000"), "open"),
            (BN, 400, '{"code":-1021}', "unknown"), (BN, 0, "", "unknown"), (BN, 200, "[]", "unknown")]:
            self.assertEqual(m.classify(venue, st, body), want, body)

    def test_open_count_never_reads_failure_as_empty(self):
        empty = "[plan] no open UM futures orders found\n"
        self.assertEqual(m.open_count(BN, 0, empty), 0)
        self.assertIsNone(m.open_count(BN, 0, "[query] failed for symbol=ALL: x\n" + empty))
        self.assertIsNone(m.open_count(BN, 1, empty))
        self.assertEqual(m.open_count(BN, 0, "[plan] open_orders=4 execute=False\n"), 4)
        self.assertEqual(m.open_count(OK, 0, "Open orders count: 0\n"), 0)
        self.assertIsNone(m.open_count(OK, 2, "ERROR: x\n"))

    def test_rapidx_open_count(self):
        plan = "[plan] backend=ltp exchange=binance spot_open_orders=%d margin_open_orders=%d perp_open_orders=%d execute=false\n"
        self.assertEqual(m.open_count(RX, 0, plan % (0, 0, 4)), 4)
        self.assertIsNone(m.open_count(RX, 1, plan % (0, 0, 0)))
        self.assertIsNone(m.open_count(RX, 0, "Error: query\n"))
        for other in ((1, 0, 0), (0, 2, 0)):
            self.assertRaises(RuntimeError, m.open_count, RX, 0, plan % other)

    def test_orders_retries_failed_queries_only(self):
        a = m.Account.__new__(m.Account)
        with unittest.mock.patch.object(m.time, "sleep"):
            for cancel, replies, want, calls in [(False, [None, None, 0], 0, 3), (False, [None] * 9, None, 4),
                                                 (True, [None, 0], None, 1)]:
                queue, seen = list(replies), []
                a.run_orders = lambda c: (seen.append(c), queue.pop(0))[1]
                self.assertEqual(a.orders(cancel), want)
                self.assertEqual(len(seen), calls)

    def account(self, tmp, state, mtime):
        f = pathlib.Path(tmp, "7.json")
        f.write_text('{"id":7,"symbol":"SUIUSDT","final_lots":null}')
        a = m.Account.__new__(m.Account)
        a.work = pathlib.Path(tmp, "w")
        a.work.mkdir()
        a.pid = lambda c: None
        a.unresolved = lambda: [(str(f), 7, "SUIUSDT", mtime)]
        a.lookup = lambda rows: {7: state}
        return a, f

    def test_resolve(self):
        for state, mtime, ok in [("absent", 1000, True), ("zero", 0, True), ("absent", 0, False),
                                 ("filled", 1000, False), ("open", 1000, False), ("unknown", 1000, False)]:
            with tempfile.TemporaryDirectory() as tmp:
                a, f = self.account(tmp, state, mtime)
                if ok:
                    a.resolve(1000)
                    self.assertEqual(json.loads(f.read_text())["final_lots"], 0)
                    self.assertIn("null", (a.work / "7.original.json").read_text())
                else:
                    with self.assertRaises(RuntimeError):
                        a.resolve(1000)
                    self.assertIsNone(json.loads(f.read_text())["final_lots"])


if __name__ == "__main__":
    unittest.main()
