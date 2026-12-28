"""独立构造订单回报，检查 IOC 方向、真实成交增量、预对冲与四腿核算。"""
from datetime import date
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from attribution import KEY, unpack
from decision_plan import prepare, stamp, windows
from pair_ledger import audit
from test_pair_ledger import sample

HERE = Path(__file__).resolve().parent
BIN = os.environ.get("PRE_TRADE_BIN", HERE.parents[1]/"target/release/pre_trade")
DAY = date(2026, 12, 28)


def set_key(row, reason):
    f = list(KEY.unpack(bytes.fromhex(row["from_key"])))
    f[12], f[14] = reason, 1 << reason
    raw = KEY.pack(*f)
    row["from_key"] = raw.hex()
    row["intent"]["key"] = unpack(raw)


class TestDecisions(unittest.TestCase):
    def test_volume_clock_and_history_cutoff(self):
        self.assertEqual(list(windows(DAY)), [stamp(DAY)+9*3600_000_000])
        self.assertEqual(list(windows(date(2026,9,21))), [stamp(date(2026,9,21))+8*3600_000_000])
        self.assertFalse(list(windows(date(2026,12,25))))
        prior = json.loads((HERE/"decision-prior.json").read_text())
        self.assertEqual(len(prior["cells"]),576)
        self.assertEqual(len(prior["fifo"]),96)
        with self.assertRaises(ValueError):
            prepare(prior, {}, date.fromisoformat(prior["days"][-1]))

    def test_taker_entry_uses_exchange_cost_and_actual_liquidity(self):
        s, rows, f = sample(rx_ioc="immediate_rx")
        set_key(rows[0], 16)
        with self.assertRaises(ValueError):
            audit(s,rows,f)
        f[0].update(liquidity="taker",charge="0.006",rebate="0")
        report = audit(s,rows,f)
        self.assertEqual(report["signals"][0]["primary"],"taker_first")
        self.assertEqual(report["cycles"][0]["fee"],"0.007")

    def test_rx_fills_first_and_parent_never_fills(self):
        s,r,f = sample(rx_ioc=None)
        set_key(r[3], 17)
        r[3]["intent"]["signals"] = {"parent_decision":1}
        # 原父单只有报单记录。RX 的真实成交与后来减仓各有一次私报。
        rows = [r[0], *r[3:6], *r[9:]]
        for i, pos in [(1,-40000000),(2,0)]:
            rows[3*i-1]["seq"] = i
            rows[3*i].update(seq=i,base_atoms=[0,0,pos],net_atoms=pos,paired_atoms=0)
        rows[-1]["filled_increments"] = 2
        c = audit(s,rows,[f[1],f[3]])["cycles"][0]
        self.assertEqual(c["status"],"orphan_closed")
        self.assertEqual(c["satellite"],0)
        self.assertEqual(c["entry_spread"],"0")
        self.assertLess(float(c["net"]),0.)

    def replay(self,venue,side,trigger):
        plan = json.loads((HERE/"sizing_plan.json").read_text())
        frame = json.loads((HERE/"sizing_tape.jsonl").read_text().splitlines()[0])
        t = frame["now_us"]
        for c in plan["assets"][0]["contracts"]:
            c.update(funding=dict(rate_bp=0.,next_us=t+30_000_000),maker_fee_bp=-0.2,taker_fee_bp=0.88)
        schedule = dict(day="2026-05-28",days=["2026-05-19","2026-05-20","2026-05-21","2026-05-22","2026-05-26"],
                        joint=[500,5],opens=[],ivp=[],fifo=[[500,0.5,0.2,0.01,3]]*96,cells=[[500,0.1,0.,0.01,0.6,10.]]*576)
        base = json.loads((HERE/"execution-models.json").read_text())
        base["train_end"] = "2026-05-26"
        def level(bid):
            return dict(bid=bid,ask=round(bid+.02,2),bid_size=4.,ask_size=4.,fair=100.01,source_us=t)
        sat = 99.8 if side==1 else 100.20
        book = dict(event="book",binance=level(100.),**{venue:level(sat)})
        events = [frame,dict(now_us=t+1000,input=book)]
        def report(i,filled):
            events.append(dict(now_us=t+1000*(1+i),input=dict(event="report",id=i,filled=filled,state="done")))
        if trigger:
            report(1,2)
            report(2,2)
        else:
            report(1,0)
            events.append(dict(now_us=t+3000,input=book))
        with tempfile.TemporaryDirectory() as tmp:
            paths = [Path(tmp)/name for name in ["plan","models","schedule"]]
            for p,o in zip(paths,[plan,base,schedule]):
                p.write_text(json.dumps(o))
            args = [BIN,'--fair-cross','replay','--plan',paths[0],'--tape','/dev/stdin','--run-id','71',
                    '--execution-models',paths[1],'--decision-plan',paths[2],'--apply-execution-models']
            out=subprocess.run(args, input=''.join(json.dumps(e)+'\n' for e in events), text=True,
                               capture_output=True,timeout=15,check=False,env={'TZ':'UTC'})
        self.assertEqual(out.returncode,0,out.stderr)
        result = [json.loads(line) for line in out.stdout.splitlines()]
        acts = [a for r in result for a in r['actions']]
        self.assertEqual(acts[0]["intent"]["key"]["primary"],"taker_first")
        self.assertEqual(acts[0]["wire"]["time_in_force"],"ioc")
        self.assertEqual(acts[0]["intent"]["key"]["side"],side)
        if trigger:
            self.assertEqual(len(acts),2)
            self.assertEqual(acts[1]["intent"]["remaining"],2)
            self.assertEqual(acts[1]["wire"]["time_in_force"],"IOC")
            self.assertEqual(acts[1]["intent"]["key"]["side"],-side)
            self.assertEqual(sum(result[-1]["assets"][0]["positions"]),0)
            self.assertEqual(result[-1]["fill_seq"],2)
        else:
            self.assertEqual(result[-1]["fill_seq"],0)
            self.assertTrue(all(a["intent"]["key"]["venue"]<2 for a in acts))
            self.assertEqual(sum(a["wire"]["time_in_force"]=="ioc" for a in acts),1)

    def test_wire_both_satellites_both_directions(self):
        for v in ("gate","bitget"):
            for s in (1,-1):
                for traded in (True,False):
                    with self.subTest(v=v,s=s,traded=traded):
                        self.replay(v,s,traded)
