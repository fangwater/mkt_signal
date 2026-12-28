"""离线对照 Intra U 本位 MARKET 和 Fair Cross RapidX。输出毫秒聚合，绝不导出订单键。"""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import statistics

from attribution import VENUES, require
from trial_latency import analyze


def stats(values):
    """输入微秒。与 trial_latency 相同的中位数、nearest rank 和小样本门槛。"""
    xs = sorted(int(v) for v in values)
    n = len(xs)
    if not n:
        return {"n": 0}
    return dict(n=n, negative=sum(x < 0 for x in xs), gt100=sum(x > 100_000 for x in xs),
                min=xs[0] / 1000, p50=statistics.median(xs) / 1000,
                p90=xs[math.ceil(.90 * n) - 1] / 1000 if n >= 10 else None,
                p95=xs[math.ceil(.95 * n) - 1] / 1000 if n >= 20 else None,
                p99=xs[math.ceil(.99 * n) - 1] / 1000 if n >= 100 else None,
                max=xs[-1] / 1000)


def clock(sent, event, read):
    require(min(sent, event, read) > 0 and read >= sent, "invalid local clock")
    return sent, event - sent, read - event, read - sent


def metrics(samples):
    return {k: stats(x[i] for x in samples)
            for i, k in enumerate(("send_event", "event_read", "total"), start=1)}


def native_cohorts(df):
    """同一交易场所内匹配。首次送单后 submit_ts 可能被查询或重试改写。"""
    cid = "client_order_id"
    fut = df[df.trading_venue.eq("BinanceFutures")]
    market = fut[fut.order_type.eq("MARKET")]
    new_rows = market[market.status.eq("NEW")]
    require(len(new_rows) > 0, "no futures MARKET NEW")
    require(market[cid].notna().all() and market.groupby(cid).create_ts.nunique().max() == 1,
            "conflicting native order identity")
    new = new_rows.sort_values(["local_ts", "ts_us"]).drop_duplicates(cid)
    require(new.amount_update.eq(0).all(), "nonempty native NEW")
    fills = market[market.status.isin(["PARTIALLY_FILLED", "FILLED"]) & market.amount_update.gt(0)]
    first = fills.sort_values(["local_ts", "ts_us"]).drop_duplicates(cid)
    # 无 NEW 的成交也要保留，避免两条路线都只选先收到 NEW 的订单。
    linked = first[first[cid].isin(new[cid])]
    unlinked = first[~first[cid].isin(new[cid])]

    def samples(frame):
        return [clock(r.create_ts, r.update_ts, r.local_ts) for r in frame.itertuples()]
    stable = new[new.create_ts.eq(new.submit_ts) & new.create_ts.ne(new.update_ts)]
    info = dict(futures_rows=len(fut), new_by_type={str(k): int(v) for k, v in
                fut.loc[fut.status.eq("NEW"), "order_type"].value_counts().items()},
                cancel_rows=int(fut.status.eq("CANCELED").sum()), new_rows=len(new_rows),
                new_unique=len(new), submit_changed=int(new.submit_ts.ne(new.create_ts).sum()),
                event_equals_create=int(new.update_ts.eq(new.create_ts).sum()),
                fills_without_new=len(first)-len(linked), new_without_fill=len(new)-len(linked),
                first_fill_with_new=metrics(samples(linked)),
                first_fill_without_new=metrics(samples(unlinked)),
                unchanged_submit=metrics(samples(stable)))
    return samples(new), samples(first), info


def rx_active(data):
    """主动 IOC 可直接收到成交。只看首次成交前的首个状态，绝不把重发或部分成交当成新单。"""
    orders, first_state, first_fill = {}, {}, {}
    for r in data:
        if r.get("event") == "intent" and r["delivered"]:
            k = r["intent"]["key"]
            if VENUES[k["venue"]] != "binance" or k["role"] != "protect":
                continue
            require(k["action"] == "place" and k["order"] not in orders, "ambiguous IOC")
            orders[k["order"]] = r["at"]
        elif (r.get("event") == "private" and not r.get("prior_flat")
              and VENUES[r["venue"]] == "binance" and r["order"] in orders):
            key = r["order"]
            sample = clock(orders[key], r["venue_event_us"], r["at"])
            first_state.setdefault(key, (r["status"], r["cumulative"], sample))
            if r["cumulative"] > 0 and r["status"] in ("PARTIALLY_FILLED", "FILLED"):
                first_fill.setdefault(key, sample)
    return dict(ioc_first_fill=list(first_fill.values()),
                ioc_initial_new=[x for status, qty, x in first_state.values()
                                 if status == "NEW" and qty == 0])


def rx_summary(paths):
    runs, groups, acks, per_run = set(), defaultdict(list), defaultdict(list), []
    sent, complete = Counter(), 0
    for path in paths:
        with path.open() as f:
            data = list(map(json.loads, f))
        rows, result = analyze(data)
        run = data[-1]["run"]
        require(run not in runs, "duplicate trial window")
        runs.add(run)
        complete += int(result["complete"])
        times = {}
        for r in data:
            if r.get("event") == "intent" and r["delivered"]:
                k = r["intent"]["key"]
                if VENUES[k["venue"]] == "binance":
                    require(k["decision"] not in times, "repeated Binance decision")
                    times[k["decision"]] = r["at"]
        local = defaultdict(list, rx_active(data))
        for r in rows:
            if r["venue"] != "binance":
                continue
            label = r["role"] + "_" + r["action"]
            sent[label] += 1
            if r["ack_us"] is not None:
                acks[label].append(r["ack_us"])
            if label in ("hedge_place", "hedge_cancel") and r["private_us"] is not None:
                t = times[r["seq"]]
                local[label].append(clock(t, t + r["send_event_us"], t + r["private_us"]))
        per_run.append({k: metrics(v) for k, v in local.items() if v})
        for k, values in local.items():
            groups[k].extend(values)
    return groups, dict(windows=len(runs), complete=complete, sent=dict(sent),
                        by_window=per_run, ack={k: stats(v) for k, v in acks.items()},
                        private={k: metrics(v) for k, v in groups.items()})


def utc(x):
    return datetime.fromtimestamp(x[0] // 1_000_000, timezone.utc)


def compare(native, rx):
    """不跨时钟去推算撮合。差值为两个独立样本的 p50 之差。"""
    hours = {utc(x).hour for x in rx}
    slots = {(utc(x).weekday(), utc(x).hour) for x in rx}
    selected = {"all": native, "same_hour": [x for x in native if utc(x).hour in hours],
                "same_weekday_hour": [x for x in native if (utc(x).weekday(), utc(x).hour) in slots]}
    rx_total = stats(x[3] for x in rx)
    totals = {k: stats(x[3] for x in xs) for k, xs in selected.items()}
    gaps = {k: round(rx_total["p50"] - v["p50"], 4) if rx and v["n"] else None
            for k, v in totals.items()}
    return dict(rx_hours_utc=sorted(hours), rx_total=rx_total, native_total=totals, delta_p50=gaps)


def summarize(df, paths):
    native, first, info = native_cohorts(df)
    rx, summary = rx_summary(paths)
    daily = defaultdict(list)
    for x in native:
        daily[utc(x).date().isoformat()].append(x)
    info.update(new=metrics(native), first_fill=metrics(first),
                new_0_to_100=stats(x[3] for x in native if 0 <= x[3] <= 100_000),
                daily={day: stats(x[3] for x in xs) for day, xs in daily.items()})
    return dict(unit="ms", day_clock="UTC send", native=info, rapidx=summary,
                comparisons=dict(maker_new=compare(native, rx["hedge_place"]),
                                 ioc_initial_new=compare(native, rx["ioc_initial_new"]),
                                 active_first_fill=compare(first, rx["ioc_first_fill"])))


if __name__ == "__main__":
    import pandas as pd

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("uniform_orders", type=Path)
    cli.add_argument("windows", nargs="+", type=Path)
    args = cli.parse_args()
    columns = ("ts_us trading_venue order_type client_order_id status create_ts submit_ts "
               "local_ts update_ts amount_update").split()
    frame = pd.read_parquet(args.uniform_orders, columns=columns,
                            filters=[("trading_venue", "==", "BinanceFutures")])
    print(json.dumps(summarize(frame, args.windows), sort_keys=True, indent=2, allow_nan=False))
