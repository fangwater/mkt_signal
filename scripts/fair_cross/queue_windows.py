"""按生效订单版本读取入队窗口。每次交付都保留当时可见的原始事件。"""
import argparse
import json
from pathlib import Path

from attribution import unpack


def require(ok, message):
    if not ok:
        raise ValueError(message)


def records(rows):
    for row in rows:
        if row.get("mode") == "replay":
            # 同一行情上先交付旧版本的窗口，再发出新版本的改价指令。
            yield from row.get("queue_windows", [])
            for order in row["actions"]:
                yield dict(order, event="replay")
        else:
            yield row


def windows(rows):
    """每次产出独立快照。第一次为 New 当时可见的数据，第二次可选，带补到的盘口。"""
    # 与策略同样按标的、场所复用槽位。离线整日读取也不能积累全部订单的原始行情。
    orders, samples = {}, {}
    for row in records(rows):
        kind = row.get("event")
        if kind in ("intent", "preview", "replay"):
            key = row["intent"]["key"]
            if key["venue"] < 2 and key["action"] in ("place", "amend"):
                raw = row["from_key"]
                require(unpack(bytes.fromhex(raw)) == key, "inconsistent from_key")
                slot = key["run"], key["asset"], key["venue"]
                previous = samples.pop(slot, {})
                require("pending" not in previous, "truncated queue batch")
                orders[slot] = key, raw, kind, row.get("at")
            continue
        if kind != "queue_window":
            continue
        e = row["evidence"]
        k, w = e["key"], e["window"]
        slot = k["run"], k["asset"], k["venue"]
        require(slot in orders, "missing queue order")
        key, raw, origin, dispatch = orders[slot]
        require(k == key and w["side"] == k["side"] and w["sent_us"] == k["time_us"]
                and e["version"] == k["version"] + int(k["action"] == "amend"),
                "queue order version mismatch")
        count, prefix = w["count"], w["at_ack"]
        require(0 <= prefix <= count <= 64 and w["sent_us"] <= w["ack_us"] <= w["as_of_us"],
                "invalid queue boundary")
        state = samples.setdefault(slot, {"events": [], "prefix": None, "done": False})
        events = state["events"]
        require(not state["done"] and row["offset"] == len(events), "missing or duplicate chunk")
        if w["supplement"]:
            old = state["prefix"]
            require(old is not None and old["after"] is None and
                    all(w[f] == old[f] for f in ("entry_us", "ack_us", "at_ack", "price")),
                    "supplement without matching New")
        else:
            require(state["prefix"] is None and count == prefix and w["as_of_us"] == w["ack_us"],
                    "invalid New prefix")
        require(state.setdefault("pending", w) == w, "mixed window chunks")
        for item in row["events"]:
            t = item["visible_us"]
            source = item["source_us"] if item["kind"] == "trade" else item["top"]["source_us"]
            require((events[-1]["visible_us"] if events else w["sent_us"]) <= t <= w["as_of_us"]
                    and source <= t and (t >= w["ack_us"] if len(events) >= prefix else t <= w["ack_us"]),
                    "noncausal queue event")
            events.append(item)
        require(len(events) <= count, "too many queue events")
        if len(events) < count:
            continue
        del state["pending"]
        if w["supplement"]:
            state["done"] = True
        else:
            state["prefix"] = w
        if w["error"] is None:
            require(events and events[0]["kind"] == "submit" and events[0]["visible_us"] == w["sent_us"],
                    "missing send snapshot")
            ms = w["entry_us"] // 1000
            require(0 < w["entry_us"] <= w["ack_us"] and w["sent_us"] // 1000 <= ms,
                    "invalid New event time")
            levels = [(i, event["top"]["source_us"] // 1000) for i, event in enumerate(events)
                      if event["kind"] == "bbo"]
            require(w["before"] == max((i for i, t in levels if t < ms), default=0)
                    and w["after"] == next((i for i, t in levels if t > ms), None),
                    "BBO not bracketed by New event time")
        yield dict(from_key=raw, key=key, version=e["version"], origin=origin,
                   dispatch_us=dispatch, window=w, events=list(events))
    require(not any("pending" in item for item in samples.values()), "truncated queue batch")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("journal", type=Path)
    args = parser.parse_args()
    with args.journal.open() as source:
        for sample in windows(json.loads(line) for line in source if line.strip()):
            print(json.dumps(sample, allow_nan=False, separators=(",", ":")))
