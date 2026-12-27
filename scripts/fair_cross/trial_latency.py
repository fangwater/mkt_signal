"""离线核对一次完整 trial 的报单、改价、撤单延迟。只输出统计和本地决策号。"""

import argparse
import csv
import json
import math
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

from attribution import VENUES, near, require, unpack, verify_prior_gate


def distribution(xs):
    """单位为微秒。小样本不发布没有分辨率的尾部分位数。"""
    s = sorted(xs)
    n = len(s)
    if not n:
        return {"n": 0}
    return {
        "n": n,
        "neg": sum(x < 0 for x in s),
        "p50": statistics.median(s),
        "p95": s[math.ceil(n * 0.95) - 1] if n >= 20 else None,
        "p99": s[math.ceil(n * 0.99) - 1] if n >= 100 else None,
        "max": s[-1],
    }


def pair(events):
    """限定在同所、同一客户订单内。未决动作重叠时只保留唯一可归属的响应。"""
    rows, pending, fills = [], defaultdict(list), []
    last_fill = 0
    for r in events:
        kind = r["event"]
        if kind == "intent":
            k = r["intent"]["key"]
            entry = {
                "seq": k["decision"],
                "opened_by": k["opened_by"],
                "venue": VENUES[k["venue"]],
                "role": k["role"],
                "action": k["action"],
                "dispatch_us": r["at"] - k["time_us"],
                "ack_us": None,
                "private_us": None,
                "send_event_us": None,
                "event_read_us": None,
            }
            require(entry["dispatch_us"] >= 0, "reversed decision clock")
            rows.append((entry, r["at"], r["intent"]["price"], []))
            pending[k["action"]].append((entry, r["at"]))
        elif kind == "response":
            # 同一动作有多个版本未决时，不用顺序猜测版本号。
            candidates = pending[r["action"]]
            if len(candidates) == 1:
                entry, sent = candidates.pop()
                require(r["at"] >= sent, "reversed response clock")
                if r["success"]:
                    entry["ack_us"] = r["at"] - sent
        elif kind == "private":
            if r["cumulative"] > last_fill:
                fills.append(r["at"] - r["venue_event_us"])
                last_fill = r["cumulative"]
            if rows:
                rows[-1][3].append(r)
    for entry, sent, price, reports in rows:
        if len(reports) != 1:
            continue
        msg = reports[0]
        cancel = entry["action"] == "cancel"
        if msg["terminal"] != cancel or msg["status"] != ("CANCELED" if cancel else "NEW"):
            continue
        if msg["cumulative"] != 0 or (not cancel and not near(price, msg["price"])):
            continue
        require(msg["at"] >= sent, "reversed private clock")
        entry["private_us"] = msg["at"] - sent
        # 交易所事件时间常为整毫秒，保留负差。禁止把拆分值解释为精确到场延迟。
        entry["send_event_us"] = msg["venue_event_us"] - sent
        entry["event_read_us"] = msg["at"] - msg["venue_event_us"]
    return [r[0] for r in rows], fills


def analyze(records):
    groups = defaultdict(list)
    counts = Counter()
    prior_gate = []
    final = run = None
    for r in records:
        require(final is None, "unexpected data after end")
        if r.get("mode") == "trial":
            final = r
            continue
        kind = r["event"]
        if kind == "intent":
            k = unpack(bytes.fromhex(r["from_key"]))
            require(k == r["intent"]["key"] and k["source"] == 3, "invalid live key")
            if run is None:
                run = k["run"]
            require(k["run"] == run, "multiple runs")
            counts[k["venue"], k["action"]] += 1
            if r["delivered"]:
                groups[k["venue"], k["order"]].append(r)
        if kind in ("private", "response"):
            require("order" in r, "receipt has no order key")
            if kind == "private" and r.get("prior_flat"):
                prior_gate.append(r)
                continue
            groups[r["venue"], r["order"]].append(r)
            counts[r["venue"], "private" if kind == "private" else "replies"] += 1
    require(final and final["trading"] and run in (None, final["run"]), "missing live summary")
    verify_prior_gate(prior_gate, final)
    for op in ("place", "amend", "cancel", "private", "replies"):
        require([counts[v, op] for v in range(3)] == final["counts"][op], "count drift")
    rows, fills = [], defaultdict(list)
    for (venue, _), events in groups.items():
        actions, samples = pair(events)
        rows.extend(actions)
        fills[VENUES[venue]].extend(samples)
    rows.sort(key=lambda r: r["seq"])
    keys = ("dispatch_us", "ack_us", "private_us", "send_event_us", "event_read_us")
    summaries = defaultdict(list)
    for row in rows:
        summaries["/".join(row[k] for k in ("venue", "role", "action"))].append(row)
    return rows, {
        "complete": final["complete"],
        "market_us": final["latency_us"],
        "fill_event_read_us": {v: distribution(fills[v]) for v in VENUES},
        "actions": {
            title: {k: distribution(a[k] for a in actions if a[k] is not None) for k in keys}
            for title, actions in summaries.items()
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, help="新建逐动作表，不含原始订单号")
    args = parser.parse_args()
    rows, summary = analyze(map(json.loads, sys.stdin))
    if args.csv and rows:
        with args.csv.open("x", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
    print(json.dumps(summary, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
