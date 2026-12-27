"""Fee mapping and order-rate tests. All market data, credentials and orders are synthetic."""
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from account_fees import schedule

HERE = Path(__file__).resolve().parent
BIN = os.environ.get("PRE_TRADE_BIN", HERE.parents[1]/"target/release/pre_trade")


class Requests(unittest.TestCase):
    def test_fee_overrides(self):
        gate = {"XCU_USDT": dict(maker_fee="-0.00005", taker_fee="0.000096", rpi_maker_fee="0")}
        bitget = [dict(symbol="COPPERUSDT", makerFeeRate="-0.00005", takerFeeRate="0.000065")]
        rx = [dict(exchangeType="BINANCE", businessType="PERP", takerFeeRate="0.000175",
                   groupList=[dict(symList=["BINANCE_PERP_COPPER_USDT"], makerFee="-0.00002", takerFee="0.000088")])]
        symbols = dict(assets=[dict(bn="COPPERUSDT", bitget="COPPERUSDT", gate="XCU_USDT")])
        required = {"COPPERUSDT": [True, True, True]}
        r = schedule(symbols, required, bitget, gate, rx)["COPPERUSDT"]
        self.assertEqual([(x["maker_fee_bp"], x["taker_fee_bp"]) for x in r.values()],
                         [(-.5,.65),(-.5,.96),(-.2,.88)])
        with self.assertRaises(ValueError):
            schedule(symbols, required, [], gate, rx)
        rx[0]["groupList"] = []
        with self.assertRaises(ValueError):
            schedule(symbols, required, bitget, gate, rx)

    def test_sliding_windows_from_real_strategy(self):
        policy = json.loads((HERE/"rate_limits.json").read_text())
        policy["bitget"].update(place=[1,2,3], hedge_reserve=[0]*3, ioc_reserve=[0]*3)
        tape = [json.loads(line) for line in (HERE/"sizing_tape.jsonl").read_text().splitlines()]
        start = tape[0]["now_us"]
        rows = [tape[0]]
        expected = [(0,0),(999_999,1),(1_000_000,0),(3_000_000,10),
                    (9_999_999,10),(10_000_000,0),(59_999_999,60),(60_000_000,0)]
        order = 0
        for dt, window in expected:
            now = start + dt
            q = dict(tape[1]["input"],gate=None)
            for v in ("binance","bitget"):
                q[v] = dict(q[v],source_us=now)
            rows.append(dict(now_us=now,input=q))
            if window == 0:
                order += 1
                rows.append(dict(now_us=now,input=dict(event="report",id=order,state="done",filled=0)))
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)/"rates.json"
            path.write_text(json.dumps(policy))
            result = subprocess.run([BIN,"--fair-cross","replay","--plan",HERE/"sizing_plan.json",
                "--rate-limits",path,"--tape","/dev/stdin","--run-id","4983"],
                input="".join(json.dumps(r)+"\n" for r in rows),capture_output=True,
                text=True,timeout=15,env={"TZ":"UTC"})
        self.assertEqual(result.returncode,0,result.stderr)
        frames = [json.loads(line) for line in result.stdout.splitlines()]
        books = [f for r,f in zip(rows,frames,strict=True) if r["input"]["event"]=="book"]
        for frame,(_,window) in zip(books,expected,strict=True):
            if window:
                self.assertEqual(frame["actions"],[])
                self.assertEqual(frame["throttles"][0]["hit"]["window_s"],window)
                self.assertEqual(frame["gross"],0)
                self.assertEqual(frame["assets"][0]["orders"],[])
            else:
                self.assertEqual(len(frame["actions"]),1)
                self.assertFalse(frame["throttles"])
        self.assertEqual(frames[-1]["throttled_total"],[4,0,0])
        self.assertEqual(frames[-1]["gross"],0)


if __name__=="__main__":
    unittest.main()
