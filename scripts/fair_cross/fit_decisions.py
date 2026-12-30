"""从已完成的五个交易日生成决策先验。只用交易所 L1、委托版本及模拟成交。"""
import argparse
from concurrent.futures import ProcessPoolExecutor
from datetime import date
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd

from execution_history import ORDER, FILL, BOOK, require
from fifo_labels import DEPTH_RULE, fifo_day


def read(path):
    return json.loads(path.read_text())


def as_of(book, ts):
    k = np.searchsorted(book["f0"], ts, side="right") - 1
    q = book[k]
    ok = ((k >= 0) & (ts - q["f0"] <= 500) & (q["f2"] > 0) & (q["f3"] > q["f2"])
          & (q["f4"] > 0) & (q["f5"] > 0))
    return q, ok


def mid(q):
    return (q["f2"] + q["f3"]) / 2


def bucket(q, b, prev, good, r):
    s, p = r["side"], r["limit"]
    ratio = np.where(s > 0, b["f2"], b["f3"]) / p
    edge = 1e4*s*(ratio-1) + .5 - .88*ratio
    move = 1e4*s*(mid(b)/np.maximum(1e-20, mid(prev))-1)
    width = 1e4*(q["f3"]-q["f2"])/mid(q)
    depth = np.where(s > 0, q["f4"], q["f5"])/r["qty"]
    return (((r["v"]*4 + np.searchsorted([1.4, 3.4, 6.4], edge, "right"))*4
             + np.where(good, np.searchsorted([-1., 1.], move, "right"), 3))*3
            + np.searchsorted([5., 20.], width, "right"))*3 + np.searchsorted([1., 10.], depth, "right")


def joint(o, ids, first):
    # 以第一腿实际撮合时钟为起点。两边均已到场且此时均未发撤，双成只记一次。
    n = k = 0
    rows = ids[np.argsort(o["asset"][ids]*2 + o["v"][ids], kind="stable")]
    group = o["asset"][rows]*2 + o["v"][rows]
    cut = np.searchsorted(group, np.arange(group.max()+3))
    for a in range(0, len(cut)-2, 2):
        for v in (0, 1):
            x = rows[cut[a+v]:cut[a+v+1]]
            y = rows[cut[a+1-v]:cut[a+2-v]]
            x = x[first[x] < 86400000]
            if not len(x) or not len(y):
                continue
            t = first[x]
            j = np.searchsorted(o["arrive"][y], t, "right")-1
            z = y[j]
            ok = ((j >= 0) & (o["side"][x] == o["side"][z]) & (o["done"][z] >= t)
                  & ((first[z] > t) | ((first[z] == t) & (v == 0))))
            for h in (x, z):
                ok &= (o["cancel"][h] == 0) | (o["cancel"][h] > t)
            n += int(ok.sum())
            k += int((ok & (first[z] <= t+100)).sum())
    return n, k


def day(job):
    data, d = job
    root = data / "fair-maker/M1LR" / d
    tape = data / "fair-turnover/gross3"
    check = read(root/"ok.json")["files"]
    for f in ("orders.bin", "fills.bin", "purpose.bin"):
        with (root/f).open("rb") as handle:
            require(hashlib.file_digest(handle, "sha256").hexdigest() == check[f], "bad ledger digest")
    require((root/"clock.txt").read_text().split() == "5 3 2 6 2 2 8 4 7 10 10 2".split(), "unexpected clock")
    names = read(tape/"live"/d/"release.json")["names"]
    o = np.memmap(root/"orders.bin", dtype=ORDER, mode="r")
    f = np.fromfile(root/"fills.bin", dtype=FILL)
    tags = np.fromfile(root/"purpose.bin", dtype="u1")
    ids = np.flatnonzero((o["role"] == 0) & (o["v"] < 2) & (tags == 0))
    fid = f["id"]-1
    require(len(tags) == len(o) and np.array_equal(o["id"][fid], f["id"]), "bad id")
    first = np.full(len(o), 100000000, "i4")
    callback = first.copy()
    np.minimum.at(first, fid, f["t"])
    np.minimum.at(callback, fid, f["report"])
    pairs = joint(o, ids, first)
    rows = ids[np.argsort(o["asset"][ids]*2+o["v"][ids], kind="stable")]
    cut = np.searchsorted(o["asset"][rows]*2+o["v"][rows], np.arange(len(names)*2+1))
    result = np.zeros((576, 7))
    for g, (i, j) in enumerate(zip(cut, cut[1:])):
        if i == j:
            continue
        v, name = g % 2, names[g//2]
        path = tape/"tape"/d
        b, l = (np.memmap(path/f"{name}.{u}.q", dtype=BOOK, mode="r") for u in [0, v+1])
        z = rows[i:j]
        ix = np.flatnonzero((f["asset"] == g//2) & (f["v"] == v))
        for review in (0, 1):
            at = o["ack"][z]+10 if review else o["sent"][z]
            ok = at < 86400000-1200
            if review:
                ok &= ((o["ack"][z] > 0) & (callback[z] > at) & (o["report"][z] > at)
                       & ((o["cancel"][z] == 0) | (o["cancel"][z] > at)))
            t, keys = at[ok], z[ok]
            r = o[keys]
            bt = t-2 if review else r["bn_t"]
            lt = t-[5, 3][v] if review else r["venue_t"]
            q, qok = as_of(l, lt)
            bn, bok = as_of(b, bt)
            prev, seen = as_of(b, bt-10)
            good = (bok & qok & (t-bt <= 500) & (t-lt <= 500) & (bt <= t) & (lt <= t)
                    & (abs(np.where(r["side"] > 0, q["f2"], q["f3"])-r["limit"]) < 1e-8))
            if not good.any():
                continue
            cells = review*288 + bucket(q[good], bn[good], prev[good], seen[good], r[good])
            keys, t, bn = keys[good], t[good], bn[good]
            result[:, 0] += np.bincount(cells, minlength=len(result))
            u = np.searchsorted(keys, fid[ix])
            valid = keys[u.clip(max=len(keys)-1)] == fid[ix]
            hit, u = f[ix[valid]], u[valid]
            age = hit["t"] - t[u]
            take = (age > ([8, 2][v] if review else 0)) & (age <= 1000)
            hit, u, age = hit[take], u[take], age[take]
            if not len(u):
                continue
            ratio = hit["qty"]/o["qty"][keys[u]]
            old, a = as_of(b, hit["t"])
            new, h = as_of(b, hit["t"]+100)
            m = np.clip(1e4*hit["side"]*np.log(np.maximum(mid(new),1e-20)/np.maximum(mid(old),1e-20)), -50, 50)
            np.add.at(result[:, 1], cells[u], ratio)
            np.add.at(result[:, 2], cells[u[a & h]], ratio[a & h])
            np.add.at(result[:, 3], cells[u[a & h]], (ratio*m)[a & h])
            # 预估成交回报后 RX 可吃边际的损耗。只在可撤且未来 40 ms 内的增量上估计。
            end, h = as_of(b, hit["t"]+14)
            side = hit["side"]
            loss = np.clip(1e4*side*np.where(side > 0, bn["f2"][u]-end["f2"],
                           bn["f3"][u]-end["f3"])/hit["price"], -50, 50)
            a = (age <= 40) & h
            np.add.at(result[:, 4], cells[np.unique(u[a])], 1)
            np.add.at(result[:, 5], cells[u[a]], ratio[a])
            np.add.at(result[:, 6], cells[u[a]], (loss*ratio)[a])
    require(np.isfinite(result).all() and (result[:,1] <= result[:,0]+1e-6).all(), "invalid fractions")
    print(d, int(result[:,0].sum()), int(result[:,4].sum()), pairs, flush=True)
    return result, pairs


def fifo_depth_fraction(days, plans):
    require(len(days) == 5 and sorted(set(days)) == days, "five ordered FIFO days required")
    fractions = {plans[d]["limits"]["depth_fraction"] for d in days}
    require(len(fractions) == 1 and 0 < min(fractions) <= 1, "inconsistent FIFO depth fraction")
    return float(min(fractions))


def fit_fifo(data, days, plans):
    """仅首次接近。按交易日累计双成支持，拒绝的起点只进入审计明细。"""
    fifo_depth_fraction(days, plans)
    history = read(data / "fair-maker/rx_samples/history.json")
    rows = pd.concat([fifo_day(data, d, history[d], plans[d]) for d in days], ignore_index=True)
    return fifo_table(rows), rows


def fifo_table(rows):
    selected = rows[rows.block == "pass"]
    groups = selected.groupby("cell")
    sums = groups[["a", "value", "value2"]].sum().reindex(range(96), fill_value=0)
    a, value, square = sums.to_numpy().T
    n = groups.size().reindex(range(96), fill_value=0).to_numpy()
    support = (selected[selected.both].groupby("cell").day.nunique()
               .reindex(range(96), fill_value=0).to_numpy())
    mu = value/(n+250)
    se = np.sqrt(np.maximum(0., square/(n+250)-mu**2)/(n+250))
    fifo = np.column_stack((n, (a+.5)/(n+1), mu, se, support))
    return fifo.tolist()


def fit(data, days, workers, rx_plans):
    fraction = fifo_depth_fraction(days, rx_plans)
    with ProcessPoolExecutor(workers) as pool:
        results, pairs = zip(*pool.map(day, [(data, d) for d in days]))
    raw = np.sum(results, axis=0)
    prior = raw.reshape(4, 144, 7).sum(axis=1).repeat(144, axis=0)
    n, frac, size, mark, hits, share, erosion = raw.T
    pn, pf, ps, pm, ph, pq, pe = prior.T
    require((pq > 0).all() and (ph > 0).all(), "missing venue prior")
    table = np.column_stack((n, (frac+200*pf/pn)/(n+200), (mark+200*pm/ps)/(size+200),
                             (hits+200*ph/pn)/(n+200), (share+20*pq/ph)/(hits+20),
                             (erosion+20*pe/pq)/(share+20)))
    fifo, _ = fit_fifo(data, days, rx_plans)
    return dict(days=days, joint=np.sum(pairs, axis=0).tolist(), cells=table.tolist(),
                fifo=fifo, fifo_depth_fraction=fraction, fifo_depth_rule=DEPTH_RULE)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("data", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--as-of", type=date.fromisoformat, required=True)
    p.add_argument("--rx-plans", type=Path, required=True,
                   help="按日期命名的 YYYY-MM-DD.json 目录，使用各日 plan 的合约规格与深度预算")
    p.add_argument("--workers", type=int, default=3)
    args = p.parse_args()
    dates = sorted(d.name for d in (args.data/"fair-maker/M1LR").glob("????-??-??")
                   if d.name < args.as_of.isoformat() and (d/"ok.json").exists())[-5:]
    require(len(dates) == 5, "five complete days required")
    plans = {d: read(args.rx_plans / f"{d}.json")["plan"] for d in dates}
    result = fit(args.data, dates, args.workers, plans)
    args.output.write_text(json.dumps(result, allow_nan=False)+"\n")
