"""按窗口去重，合并报撤动作和成交增量。只输出聚合，使用本地存档，不查账户。"""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from attribution import VENUES, require
from trial_latency import analyze, distribution


def windows(actions, name):
    """报单与撤单分开计时。只选可覆盖两种动作的现有预测窗，保留长尾。"""
    d = [actions.get(name + "/entry/" + op, {}).get("send_event_us", {}) for op in ("place", "cancel")]
    def choose(q):
        if any(v.get("n", 0) < 20 or not v.get(q) or v[q] <= 0 for v in d):
            return None
        delay = max(v[q] for v in d)
        return next((h for h in (5, 10, 16, 50, 100, 500, 1000) if 1000 * h >= delay), None)
    return {"horizon_ms": choose("p50"), "stress_horizon_ms": choose("p95")}


def summarize(paths):
    runs = set()
    completed = 0
    actions, fills, firsts, handoff = (defaultdict(list) for _ in range(4))
    for path in paths:
        with path.open() as handle:
            data = list(map(json.loads, handle))
        rows, _ = analyze(data)
        run = data[-1]["run"]
        # complete 表示试跑结束后本地归零与核验，时钟只取已完整匹配的动作。
        completed += int(data[-1]["complete"])
        require(run not in runs, "repeated window")
        runs.add(run)
        for row in rows:
            group = "/".join(row[k] for k in ("venue", "role", "action"))
            actions[group].append(row)
        orders, seen, pending = {}, Counter(), {}
        for r in data:
            kind = r.get("event")
            if kind == "intent" and r["delivered"]:
                k = r["intent"]["key"]
                if k["action"] != "place":
                    continue
                key = k["venue"], k["order"]
                require(key not in orders, "duplicate placement")
                pair = r["intent"]["pair"]
                orders[key] = k, pair["action"]
                asset = k["asset"]
                if not any(pair["positions"]) or pair["action"] not in ("hedge_open", "build"):
                    pending.pop(asset, None)
                if k["venue"] == 2 and pair["action"] == "hedge_open":
                    first = pending.pop(asset, None)
                    if first:
                        name, event_time, read_at, v, side = first
                        if k["side"] != -side or side * pair["positions"][v] <= 0:
                            continue
                        require(r["at"] >= read_at, "reversed handoff clock")
                        handoff[name + "/read_to_rx_send"].append(r["at"] - read_at)
                        handoff[name + "/event_to_rx_send"].append(r["at"] - event_time)
            elif kind == "private" and not r.get("prior_flat"):
                key = r["venue"], r["order"]
                if r["cumulative"] <= seen[key]:
                    continue
                require(key in orders, "fill without matched placement")
                k, leg = orders[key]
                tag = VENUES[k["venue"]] + "/" + k["role"]
                latency = r["at"] - r["venue_event_us"]
                fills[tag].append(latency)
                if seen[key] == 0:
                    firsts[tag].append(latency)
                    if k["role"] == "entry" and leg == "build":
                        pending.setdefault(k["asset"], (tag, r["venue_event_us"], r["at"], k["venue"], k["side"]))
                seen[key] = r["cumulative"]
    out = {}
    for name, rs in actions.items():
        out[name] = {"sent": len(rs)}
        for k in ("dispatch_us", "ack_us", "private_us", "send_event_us", "event_read_us"):
            out[name][k] = distribution([row[k] for row in rs if row[k] is not None])
    return dict(windows=len(runs), trial_complete=completed, units="us", actions=out,
                transmission={v: windows(out, v) for v in ("bitget", "gate")},
                first_fill={k: distribution(v) for k, v in firsts.items()},
                increments={k: distribution(v) for k, v in fills.items()},
                handoff={k: distribution(v) for k, v in handoff.items()})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("windows", nargs="+", type=Path)
    print(json.dumps(summarize(cli.parse_args().windows), sort_keys=True, indent=2, allow_nan=False))
