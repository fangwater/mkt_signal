"""Synthetic, isolated wire replay. No account or network input."""
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from spread_plan import make

HERE = Path(__file__).resolve().parent
BIN = os.environ.get("PRE_TRADE_BIN", HERE.parents[1]/"target/release/pre_trade")
DAY = "2026-09-30"
PRIOR = ["2026-09-23","2026-09-24","2026-09-25","2026-09-28","2026-09-29"]


class SpreadReplay(unittest.TestCase):
    def play(self, v, side, apply):
        now = int(dt.datetime.fromisoformat(DAY+'T15:00:00+00:00').timestamp())*1_000_000
        frame = json.loads((HERE/'sizing_tape.jsonl').read_text().splitlines()[0])
        delta = now - frame['now_us']

        def shift(x):
            if isinstance(x, dict):
                return {k:shift(v) for k,v in x.items()}
            if isinstance(x, list):
                return list(map(shift,x))
            return (x+delta) if type(x)==int and x>10**15 else x

        plan = shift(json.loads((HERE/'sizing_plan.json').read_text()))
        for i, c in enumerate(plan['assets'][0]['contracts']):
            c.update(funding=dict(next_us=now+30_000_000, rate_bp=0.),
                     maker_fee_bp=-.20 if i==2 else -.50,taker_fee_bp=.88)
        daily = [dict(day=d,symbol='XAU',venue=v,session='regular',starts=60,low=3,
                      high=3,low_flip=1,high_flip=1,k_width=6.,width=5.) for d in PRIOR]
        spread = make(DAY,PRIOR,plan,daily)
        events = [shift(frame)]

        def book(step, bid, fair):
            t = now+1000*step
            def level(p,f):
                return dict(bid=p,ask=round(p+.02,2),bid_size=3.,ask_size=3.,fair=f,source_us=t)
            sat = dict(level(bid,fair),slow_bp=-6.*side,basis_bp=-6.*side)
            events.append(dict(now_us=t,input=dict(event='book',binance=level(100.,100.01),**{v.lower():sat})))

        def fill(step, number):
            events.append(dict(now_us=now+step*1000,input=dict(event='report',id=number,filled=1,state='done')))

        book(1, 99.90 if side==1 else 100.10, 100.)
        fill(2,1)
        fill(3,2)
        book(4, 99.96 if side==1 else 100.04, 99.95 if side==1 else 100.07)
        if apply:
            fill(5,3)
            fill(6,4)
        with tempfile.TemporaryDirectory() as tmp:
            p, q = Path(tmp)/"plan.json",Path(tmp)/"spread.json"
            p.write_text(json.dumps(plan))
            q.write_text(json.dumps(spread))
            args = [BIN, '--fair-cross','replay','--plan',p,'--tape','/dev/stdin','--run-id','97',
                    '--execution-models',HERE/'execution-models.json','--spread-plan',q]
            if apply:
                args.append('--apply-execution-models')
            run = subprocess.run(args, input=''.join(json.dumps(r)+'\n' for r in events), text=True,
                                 capture_output=True, timeout=15, check=False,env={'TZ':'UTC'})
        self.assertEqual(run.returncode,0,run.stderr)
        records = list(map(json.loads,run.stdout.splitlines()))
        items = [a for r in records for a in r['actions']]
        actions = [a['intent']['pair']['action'] for a in items]
        self.assertEqual(actions,['build','hedge_open']+(['unwind','hedge_close'] if apply else []))
        self.assertEqual(items[0]['intent']['pair']['spread']['regime'],'two_sided')
        self.assertIsNotNone(items[0]['intent']['execution']['protection'])
        last = records[-1]
        self.assertFalse(last['locked'] or last['reconcile'])
        self.assertEqual(last['execution_models'][v.lower()]['round_trip_extra'],1)
        if apply:
            release = items[2]['intent']
            self.assertLess(release['test']['hedge_bp'],0.)
            self.assertGreater(release['pair']['round_trip']['taker_bp'],.4)
            self.assertTrue(release['pair']['round_trip']['applied'])
            self.assertIsNotNone(release['execution']['waiting']['response_50ms'])
            self.assertTrue(all(a['wire']['reduce_only'] for a in items[2:]))
            self.assertEqual(last['assets'][0]['positions'],[0,0,0])
            self.assertEqual(last['fill_seq'],4)
            self.assertEqual(last['gross'],0)
        else:
            self.assertEqual(last['fill_seq'],2)
            self.assertGreater(last['gross'],0)

    def test_both_venues_and_sides(self):
        for v in ('Gate','Bitget'):
            for side in (1,-1):
                for apply in (False,True):
                    with self.subTest(v=v,side=side,apply=apply):
                        self.play(v,side,apply)
