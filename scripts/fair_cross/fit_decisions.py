"""从已完成的五个交易日生成决策先验。只用交易所 L1、委托版本及模拟成交。"""
import argparse
from concurrent.futures import ProcessPoolExecutor
from datetime import date
import hashlib
import json
from pathlib import Path

import numpy as np

from execution_history import ORDER, FILL, BOOK, require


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



def rx_table(data, d, receipt, maker_fee=-.20, taker_fee=.88):
    """保持同一批实际预测起点和两种到场量，用 RX 费率重估提前相对等待的收益。"""
    import pandas as pd
    table = data/"fair-maker/rx_samples"/(d+".parquet")
    root = data/"fair-turnover/gross3"
    names = read(root/"live"/d/"release.json")["names"]
    with table.open("rb") as handle:
        require(hashlib.file_digest(handle,"sha256").hexdigest() == receipt["rows"], "bad FIFO rows")
    with (data/"fair-maker/M1LR"/d/"ok.json").open("rb") as handle:
        require(hashlib.file_digest(handle,"sha256").hexdigest() == receipt["source"], "wrong FIFO sample clock")
    frame = pd.read_parquet(table)
    for i, r in frame.groupby("asset"):
        b = np.memmap(root/"tape"/d/(names[i]+".0.q"),mode="r",dtype=BOOK)
        ts = r.t.to_numpy()
        wait = ts+np.minimum(100, r.lag.fillna(100).to_numpy())
        get = lambda t: b[b["f0"].searchsorted(t,"right")-1]
        now, later, end = get(ts-2), get(wait-2), get(ts+103)
        side, q = r.side.to_numpy(), r.proposed.to_numpy()
        amount = r.parent_frac.to_numpy()*q
        def value(book, filled, maker, taker):
            px = np.where(side>0,book["f3"],book["f2"])
            diff = amount-filled
            price = np.where(side*diff>=0,end["f2"],end["f3"])
            depth = np.where(side*diff>=0,end["f4"],end["f5"])
            fees = -maker*filled*px-taker*np.abs(diff)*price
            return ((side*(filled*px+diff*price)*1.e4+fees)/mid(now)-5*np.maximum(0,np.abs(diff)-depth))/q
        def delta(maker,taker):
            x = value(now,r.early_frac.to_numpy()*q,maker,taker)
            y = value(later,r.wait_frac.to_numpy()*q,maker,taker)
            return np.clip(x-y,-30,30)
        # 独立还原归档毛量与费用的差额，避免时钟、方向或合约乘数错位。
        require(np.allclose(delta(-.5,1.75),r.raw,atol=1e-6,rtol=0),"FIFO label mismatch")
        v = delta(maker_fee,taker_fee)
        v = np.where(r.early_frac>r.parent_frac+1e-9,np.minimum(v,0.),v)
        frame.loc[r.index,"value"] = v
        frame.loc[r.index,"value2"] = v*v
    return frame.groupby("cell")[["n","a","b","both","wrong","wait","value","value2"]].sum().reindex(range(96),fill_value=0).to_numpy()


def fit(data, days, workers):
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
    history = read(data/"fair-maker/rx_samples/history.json")
    x = np.stack([rx_table(data,d,history[d]) for d in days])
    n, a, b, both, wrong, wait, val, square = x.sum(axis=0).T[:8]
    mu = val/(n+250)
    se = np.sqrt(np.maximum(0., square/(n+250)-mu**2)/(n+250))
    fifo = np.column_stack((n, (a+.5)/(n+1), mu, se, (x[:,:,3]>0).sum(axis=0)))
    return dict(days=days, joint=np.sum(pairs, axis=0).tolist(), cells=table.tolist(), fifo=fifo.tolist())


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("data", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--as-of", type=date.fromisoformat, required=True)
    p.add_argument("--workers", type=int, default=3)
    args = p.parse_args()
    dates = sorted(d.name for d in (args.data/"fair-maker/M1LR").glob("????-??-??")
                   if d.name < args.as_of.isoformat() and (d/"ok.json").exists())[-5:]
    require(len(dates) == 5, "five complete days required")
    args.output.write_text(json.dumps(fit(args.data, dates, args.workers), allow_nan=False)+"\n")
