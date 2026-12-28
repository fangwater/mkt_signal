#!/usr/bin/env python3
"""Generate an offline, synthetic Binance + one venue exercise and check determinism."""
import argparse
import json
import subprocess
from pathlib import Path

DAY = "2026-09-30"
T = 1_790_775_000_000_000
HISTORY = [f"2026-09-{i}" for i in range(21, 26)]
COLUMNS = ("imbalance cube micro_bps imb_pulse ofi8 ofi32 mid8 mid32 net_trades "
           "micro_move fast_pulse spread_imb peer_imbalance peer_move").split()


def generate(out, gate):
    out.mkdir(parents=True, exist_ok=False)

    def save(name, value):
        (out/name).write_text(json.dumps(value, indent=2)+"\n")

    venue, code = ("gate", "A_USDT") if gate else ("bitget", "AUSDT")
    a = dict(asset="A", bn="AUSDT", peers=[["B", 1]], spot=["ASPOT"], **{venue: code})
    if gate:
        a["gate_size"] = 0.01
    save("symbols.json", dict(generated_ms=T//1000-1, assets=[a, dict(asset="B", bn="BUSDT")]))
    common = dict(symbol="A", day=DAY, status="shadow", peers={"B": 1}, history=HISTORY)
    save("center.json", dict(**common, version="direct14-decision-v1", instrument="AUSDT",
         historical_fixture=True, clock="decision_to_source", start_ms=T//1000, stop_ms=T//1000+60_000,
         available_ms=T//1000, primary_ms=100, horizons_ms=[100,16], half_life_ms=1_800_000,
         columns=COLUMNS, gram=[[float(i==j) for i in range(14)] for j in range(14)],
         cross=[[0.3,0.2]] + [[0.,0.]]*13))
    save("baseline.json", dict(**common, horizon="u16", beta_L=[0.5]+[0.]*11, beta_P=[0.3,0.1]))
    fields = ("v side bn_age bn_gap bn_skew bn_spread signed_local signed_peer bn_back100 bn_back500").split()
    fields += [f"s100_{g}_{k}" for g in ("self","peer","index") for k in ("ok","r100","r500","imb")]

    def model(full):
        names = [k for i,k in enumerate(fields) if full or i<=14 or i==18]
        beta = [0.]*(len(names)+1)
        if full:
            beta[18] = 1.
        return dict(fields=names, day=DAY, beta=beta, mu=[0.]*len(names), sd=[1.]*len(names))

    pair = dict(q=model(True), selfQ=model(False))
    save("us.json", dict(day=DAY, trained_through=HISTORY[-1], format="peer_strategy_v1",
         automatic_actions=False, open_us=0, close_us=86_400_000_000,
         config=dict(enabled=True, profile_days=5, min_observations=100, min_score_days=5,
                     normal_ms=500, slow_ms=1000, max_age_ms=500, maker_cost_bp=1.65),
         models={"500":pair,"1000":pair}, roster=[
             dict(day=DAY, through=HISTORY[-1], symbol="A", liquidity="MID", transmission="MID",
                  prior_days=5, scored_through=HISTORY[-1], prior_sse_gain=0.1, ms=500, reason="eligible")]))
    save("mapping.json", dict(ric={"B":"B.O"}, routes={"A":{"self":[],"peer":[["B",1]],"index":[]}}))
    bars = [dict(venue=v,end_us=T-60_000_000*i,close=100.,anchor=100.,turnover=100.)
            for v in (venue,"spot") for i in reversed(range(12))]
    save("config.json", dict(day=DAY, symbols="symbols.json", targets=[dict(asset="A", center="center.json",
         baseline="baseline.json", spot=dict(symbol="ASPOT",scale=1.), bars=bars)],
         us=dict(release="us.json",mapping="mapping.json")))
    seq = [0,0]
    with (out/"events.jsonl").open("w") as tape:
        def emit(**data):
            tape.write(json.dumps(data)+"\n")

        for i in range(241):
            t = T + 50_000*i
            for v,idx,sym in [(0,1,"BUSDT"), (0,0,"AUSDT"), (1,0,"ASPOT"), (3 if gate else 2,0,code)]:
                k = int(v>=2)
                common = dict(visible_us=t, venue=v, asset=idx, symbol=sym, stream="tf", update_id=i+1)
                if i==0 and v==0 and idx==0:
                    emit(**common, seq=seq[k], match_us=t-3_000, kind=2, bid=100., bid_size=1., side=1)
                    seq[k]+=1
                emit(**common, seq=seq[k], match_us=0 if v==1 else t-2_000, send_us=t-1_000,
                     kind=1, bid=99.99, ask=100.01, bid_size=3., ask_size=1.)
                seq[k]+=1
            emit(visible_us=t,stream="sip",seq=i,symbol="B",sip_ns=(t-50_000)*1000,
                 bid=99.99,ask=100.01,bid_size=3.,ask_size=1.)
        emit(visible_us=t+5_000,stream="timer")
    return venue


def check(binary, out, venue):
    cmd = [str(binary.resolve()),"--pricing",str(out/"config.json"),"--events",str(out/"events.jsonl")]
    run = subprocess.run(cmd, capture_output=True, check=True)
    repeat = subprocess.run(cmd, capture_output=True, check=True)
    assert run.stdout == repeat.stdout and run.stderr == repeat.stderr
    events = [json.loads(r) for r in run.stdout.splitlines()]
    assert all(e["visible_us"] == e["price"]["decision_us"] for e in events)
    assert [e["close"] for e in events] == ["binance", "spot", venue]*241
    assert all(b["seq"]>a["seq"] for a,b in zip(events,events[1:]))
    rows = [e["price"] for e in events if e["close"]==venue]
    summary = json.loads(run.stderr)
    assert len(rows)==241 and rows[31]["status"]=="micro_trend_warmup"
    last = rows[-1]
    assert last["fair_price_100ms"]["labels_used"]>0 and last["spot"]["status"]=="ok"
    assert last["gate" if venue=="bitget" else "bitget"] is None
    assert last[venue]["us_buy"]["us_adjustment_bp"]==0.5
    assert last[venue]["us_sell"]["us_adjustment_bp"]==-0.5
    print(venue, "identical output on repeat,", summary["eligible"], "eligible origins")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path,help="New directory for the fixture")
    parser.add_argument("--binary",type=Path,default=Path("target/debug/fair_cross"))
    parser.add_argument("--venue",choices=("gate","bitget"),default="gate")
    args=parser.parse_args()
    check(args.binary,args.output,generate(args.output,args.venue=="gate"))
