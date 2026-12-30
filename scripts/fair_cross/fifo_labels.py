"""固定 M1LR 首次接近队尾的预测起点，按 RX 的可报量重算提前和等待两个动作。"""
import gzip
import hashlib
import json
import math

import numpy as np
import pandas as pd

from execution_history import BOOK, FILL, require


ATOMS = 100_000_000
MAX_AGE_US = 500_000
DEPTH_RULE = "headroom_v1"
TRADE = np.dtype("<i4,<i4,<f8,<f8")


def checked(path, digest):
    with path.open("rb") as handle:
        require(hashlib.file_digest(handle, "sha256").hexdigest() == digest, f"bad digest {path}")


def archived_terms(data, day, names):
    """原研究的步长、最小量和名义。即使新计划删掉标的，也要验证它的旧标签。"""
    path = data / "el-dev/kit/plans" / f"{day}.json.gz"
    with gzip.open(path) as f:
        doc = json.load(f)
    plan = doc["plan"][0].replace("@TAPE@", doc["original_tape"])
    require(hashlib.sha256(plan.encode()).hexdigest() == doc["reference"]["inputs"]["plan"][0],
            "bad archived plan")
    header = plan.splitlines()[0].split()
    maker, taker = map(float, header[11:13])
    lines = [s.split() for s in plan.splitlines()[15:15 + len(names)]]
    require([r[0] for r in lines] == names, "wrong FIFO asset mapping")
    return np.array([r[2:5] for r in lines], dtype=float), maker, taker


def parent_fills(rows, fills):
    """首笔私报决定等待动作。成交标签按撮合时间累计，包括尚未回报的成交。"""
    ids, t = rows.id.to_numpy(), rows.t.to_numpy()
    require(rows.id.is_unique, "repeated FIFO checkpoint")
    order = np.argsort(ids)
    k = order[np.searchsorted(ids[order], fills["id"]).clip(max=len(ids)-1)]
    take = ids[k] == fills["id"]
    k, f = k[take], fills[take]
    require(all(np.array_equal(rows[c].to_numpy()[k], f[c]) for c in ("asset", "side", "v")),
            "FIFO parent identity mismatch")
    first, ix = np.unique(k, return_index=True)
    lag = np.full(len(ids), np.nan)
    lag[first] = f["report"][ix] - t[first]
    require((lag[first] > 0).all() and np.array_equal(lag, rows.lag, equal_nan=True),
            "FIFO callback mismatch")
    amount = np.zeros(len(ids))
    amount[first] = np.where(lag[first] < 100, f["qty"][ix], 0.)
    keep = f["t"] <= t[k] + 100
    cum = np.bincount(k[keep], weights=f["qty"][keep], minlength=len(ids))
    return cum, amount, t + np.where(lag < 100, lag, 100).astype("i4")


def valid(b):
    return (((b["f1"] & 4) == 0) & (b["f2"] > 0) & (b["f3"] > b["f2"])
            & (b["f4"] > 0) & (b["f5"] > 0))


def intervals(times, start, end):
    """逐行展开 (start, end] 的行情区间，允许多个候选的时钟重叠。"""
    lo = times.searchsorted(start, "right")
    count = times.searchsorted(end, "right") - lo
    row = np.repeat(np.arange(len(start)), count)
    return row, (lo + count - count.cumsum())[row] + np.arange(len(row))


def capacity(book, trades, start, deadline, side, px):
    """side 是父单方向。RX 反向同价排在到场显示量之后，撤单不增加可成量。

    归档同毫秒先成交再更新盘口，最后新委托到场。离档当毫秒仍计同价逐笔。
    """
    at = book["f0"].searchsorted(start, "right") - 1
    b = book[at]
    sell = side > 0
    ahead = np.where(sell, b["f5"], b["f4"])
    same = np.abs(np.where(sell, b["f3"], b["f2"]) - px) < 1e-9
    end = np.where((at >= 0) & valid(b) & same & (start < deadline), deadline, start)
    r, ix = intervals(book["f0"], start, end)
    q = book[ix]
    changed = np.where(sell[r], q["f3"] != book["f3"][ix-1], q["f2"] != book["f2"][ix-1])
    leave = ~valid(q) | changed | ((q["f1"] & np.where(sell[r], 2, 1)) != 0)
    np.minimum.at(end, r[leave], q["f0"][leave])
    r, ix = intervals(trades["f0"], start, end)
    tr = trades[ix]
    matched = (tr["f1"] == side[r]) & (np.abs(tr["f2"] - px[r]) < 1e-9)
    traded = np.bincount(r[matched], weights=tr["f3"][matched], minlength=len(start))
    return np.maximum(0., traded - ahead)


def outcomes(q, source, first, step, wait_min, early_cap, wait_cap, side, now, later, end,
             maker_fee, taker_fee):
    """仅使用已固定的报量和队列容量。等待对照按首笔回报量及当时开仓门槛下单。"""
    def rounded(x):
        return step * np.floor(x / step + 1e-8)

    active = q > 0
    base = np.where(active, q, 1.)
    parent = np.minimum(q, source)
    early = np.minimum(q, rounded(early_cap))
    wait_order = np.minimum(q, rounded(np.minimum(q, first)))
    # 同一整数格换算为实物量时，乘步长和除原子数可能相差一个浮点末位。
    wait_order = np.where(np.nextafter(wait_order, np.inf) >= wait_min, wait_order, 0.)
    wait = np.minimum(wait_order, rounded(wait_cap))

    def value(book, filled):
        px = np.where(side > 0, book["f3"], book["f2"])
        diff = parent - filled
        price = np.where(side*diff >= 0, end["f2"], end["f3"])
        depth = np.where(side*diff >= 0, end["f4"], end["f5"])
        fees = -maker_fee*filled*px - taker_fee*np.abs(diff)*price
        mid = (now["f2"] + now["f3"]) / 2
        return ((side*(filled*px + diff*price)*1.e4 + fees)/mid
                - 5*np.maximum(0., np.abs(diff)-depth))/base

    raw = np.clip(value(now, early) - value(later, wait), -30., 30.)
    gain = np.where(early/base > parent/base + 1e-9, np.minimum(raw, 0.), raw)
    a = active & (parent + 1e-9 >= q)
    b = active & (early + 1e-9 >= q)
    return dict(a=a, b=b, both=a & b, wrong=~a & b, wait=wait > 0, raw=raw,
                parent_qty=parent, early_qty=early, wait_qty=wait, wait_order=wait_order,
                parent_frac=parent/base, early_frac=early/base, wait_frac=wait/base,
                value=gain, value2=gain*gain)


def grid(asset):
    """对应 Instrument.prepare_execution_grid，记账单位可能小于 RX 原生步长。"""
    contracts = asset["contracts"]
    native = [(c["native_atoms_per_lot"], c["native_step_atoms"]) for c in contracts if c["enabled"]]
    require(all(n > 0 and s > 0 for n, s in native), "invalid native step")
    scale = math.lcm(*(n // math.gcd(n, s) for n, s in native))
    require(asset["base_atoms_per_lot"] > 0 and asset["base_atoms_per_lot"] % scale == 0
            and all(n % scale == 0 for n, _ in native), "nonintegral RX unit")
    atoms = asset["base_atoms_per_lot"] // scale
    rx = contracts[2]
    step = max(1, rx["native_step_atoms"] // (rx["native_atoms_per_lot"] // scale))
    mode = asset.get("rx_small_ioc", "disabled")
    require(mode in ("disabled", "long", "short", "both"), "invalid RX exit rule")
    return dict(base_atoms_per_lot=atoms, step_lots=step, min_lots=rx["min_lots"]*scale,
                max_lots=rx["max_order_lots"]*scale, min_notional=rx["min_notional"],
                long=mode in ("long", "both"), short=mode in ("short", "both"),
                maker_fee=rx["maker_fee_bp"], taker_fee=rx["taker_fee_bp"])


def minimum(g, price):
    amount = np.ceil(g["min_notional"] / (price * g["base_atoms_per_lot"] / ATOMS))
    n = np.maximum(amount, g["min_lots"])
    return np.ceil(n / g["step_lots"]) * g["step_lots"]


def size(g, parent, side, bid, price, depth, fraction):
    """与 rx_prehedge 一致的整数核量。size_block 只表示本次盘口和合约门槛。"""
    atoms, step = g["base_atoms_per_lot"], g["step_lots"]
    lots = np.rint(parent * ATOMS / atoms).astype("i8")
    require(np.allclose(lots*atoms/ATOMS, parent, atol=1e-9, rtol=0), "off-grid FIFO parent")
    quarter = lots // 4 // step * step
    cap = np.floor(depth*fraction*ATOMS/atoms).clip(max=2**32-1).astype("i8") // step * step
    n = np.minimum(quarter, cap)
    opening = minimum(g, price)
    # RX 方向与父单相反。单步豁免不改变整张开仓的金额要求。
    waive = np.where(side < 0, g["long"], g["short"])
    exit_ok = ((g["min_lots"] <= step) & (step <= g["max_lots"])
               & (waive | (minimum(g, bid) == step)))
    reason = np.select([quarter == 0, n == 0, n > g["max_lots"], n < opening, ~exit_ok],
                       ["below_step", "depth", "order_cap", "below_minimum", "orphan_grid"], default="pass")
    approved = np.where(reason == "pass", n, 0)
    quantity = approved * atoms / ATOMS
    return dict(parent_lots=lots, parent=(atoms / ATOMS)*lots, quarter_lots=quarter, depth_cap_lots=cap,
                executable_lots=approved, executable=quantity, size_block=reason,
                depth_ratio=np.divide(depth, quantity, out=np.zeros_like(quantity), where=quantity > 0))


def cell(rows, parent, depth_ratio, adverse, *, spare=None):
    """旧深度比只用于还原归档。新表先判断核后预算是否剩余完整原生步长。"""
    rank = 2*rows.later.to_numpy(dtype="i8") + (rows.ahead.to_numpy() > 1e-9)
    if spare is None:
        depth = np.searchsorted([2., 10.], depth_ratio, "left")
    else:
        depth = np.where(spare, 1 + (depth_ratio > 10.), 0)
    bucket = (rows.v.to_numpy()*4 + rank)*3 + depth
    return (bucket*2 + (rows.total.to_numpy()+1e-9 >= parent))*2 + adverse


def exclusions(audit, ttl_us):
    """保留独立核量结果。先判断队列和行情是否有效，再记录数量门的互斥原因。"""
    known = audit.plan_asset >= 0
    block = audit.size_block.to_numpy().copy()
    block[known & (audit.age_us > min(MAX_AGE_US, ttl_us))] = "stale_book"
    block[known & ((audit.ahead > audit.parent) | (audit.total <= 0.))] = "queue"
    return block


def prices_and_capacity(root, names, rows, wait):
    t, side = rows.t.to_numpy(), rows.side.to_numpy()
    now, prev, later, end = np.empty((4, len(rows)), dtype=BOOK)
    early_cap, wait_cap = np.empty((2, len(rows)))
    for i, ix in rows.groupby("asset").indices.items():
        book = np.memmap(root / f"{names[i]}.0.q", mode="r", dtype=BOOK)
        path = root / f"{names[i]}.0.t"
        trades = np.memmap(path, mode="r", dtype=TRADE) if path.stat().st_size else np.empty(0, TRADE)
        # M1LR 的 RX 行情延迟 2ms，报单到场 3.5ms。只使用整毫秒事件。
        times = np.array([t[ix]-2, t[ix]-12, wait[ix]-2, t[ix]+103])
        k = book["f0"].searchsorted(times, "right") - 1
        require((k >= 0).all(), "missing FIFO book")
        now[ix], prev[ix], later[ix], end[ix] = book[k]
        send = np.r_[t[ix], wait[ix]]
        direction = np.tile(side[ix], 2)
        seen = np.r_[now[ix], later[ix]]
        px = np.where(direction > 0, seen["f3"], seen["f2"])
        space = capacity(book, trades, send+3, np.tile(t[ix]+100, 2), direction, px)
        early_cap[ix], wait_cap[ix] = np.split(space, 2)
    require((valid(now) & valid(prev)).all(), "invalid FIFO input")
    return now, prev, later, end, early_cap, wait_cap


def fifo_day(data, day, receipt, plan):
    table = data / "fair-maker/rx_samples" / f"{day}.parquet"
    ledger = data / "fair-maker/M1LR" / day
    tape = data / "fair-turnover/gross3"
    checked(table, receipt["rows"])
    checked(ledger / "ok.json", receipt["source"])
    checked(ledger / "fills.bin", json.loads((ledger / "ok.json").read_bytes())["files"]["fills.bin"])
    require((ledger / "clock.txt").read_text().split() == "5 3 2 6 2 2 8 4 7 10 10 2".split(),
            "unexpected FIFO clock")
    names = json.loads((tape / "live" / day / "release.json").read_bytes())["names"]
    rows = pd.read_parquet(table)
    require(len(rows) and rows.asset.between(0, len(names)-1).all()
            and rows.side.isin([-1, 1]).all() and rows.v.isin([0, 1]).all(), "invalid FIFO sample")
    source, first, wait = parent_fills(rows, np.fromfile(ledger / "fills.bin", dtype=FILL))
    now, prev, later, end, early_cap, wait_cap = prices_and_capacity(tape / "tape" / day, names, rows, wait)
    side = rows.side.to_numpy()
    depth = np.where(side > 0, now["f5"], now["f4"])
    px = np.where(side > 0, now["f3"], now["f2"])
    wait_px = np.where(side > 0, later["f3"], later["f2"])
    adverse = -side*1e4*((now["f2"] + now["f3"])/(prev["f2"] + prev["f3"])-1.) >= 1.

    # 先独立重放旧口径。只校验净 bp 会漏掉两个动作金额同时错却相互抵消的样本。
    proposed = rows.proposed.to_numpy()
    old_terms, old_maker, old_taker = archived_terms(data, day, names)
    step, minimum_qty, notional = old_terms[rows.asset].T
    old_min = np.maximum(minimum_qty-1e-9, (notional-1e-9)/wait_px)
    inputs = early_cap, wait_cap, side, now, later, end
    old = outcomes(proposed, source, first, step, old_min, *inputs, old_maker, old_taker)
    require(np.array_equal(cell(rows, rows.qty.to_numpy(), depth/proposed, adverse), rows.cell)
            and np.allclose(px, rows.price, atol=1e-9, rtol=0), "FIFO feature mismatch")
    for key in ("a", "b", "both", "wrong", "wait", "parent_frac", "early_frac", "wait_frac", "raw"):
        require(np.allclose(old[key], rows[key], atol=1e-6 if key == "raw" else 1e-9, rtol=0),
                f"FIFO {key} mismatch on {day}")

    # 两边标的池、顺序可以不同。旧起点保留原 asset，另记新计划的行号。
    specs = {a["symbol"]: (i, a) for i, a in enumerate(plan["assets"])}
    require(len(specs) == len(plan["assets"]), "duplicate RX symbol")
    terms = []
    for name in names:
        idx, asset = specs.get(name + "USDT", (-1, None))
        if asset is None or not asset["contracts"][2]["enabled"]:
            terms.append(dict(plan_asset=-1))
        else:
            terms.append(dict(plan_asset=idx, **grid(asset)))
    rules = pd.DataFrame(terms).iloc[rows.asset].reset_index(drop=True)
    known = rules.plan_asset.to_numpy() >= 0
    require(known.any(), "missing all FIFO specifications")
    # 缺规格行不参与核量和训练。
    g = {k: rules[k].to_numpy()[known] for k in rules.columns}
    for k in ("base_atoms_per_lot", "step_lots", "min_lots", "max_lots"):
        g[k] = g[k].astype("i8")
    g["long"], g["short"] = g["long"].astype(bool), g["short"].astype(bool)
    limits = plan["limits"]
    sized = size(g, rows.qty.to_numpy()[known], side[known], now["f2"][known], px[known],
                 depth[known], limits["depth_fraction"])
    audit = rows[["asset", "id", "v", "side", "t", "qty", "proposed", "price", "later",
                  "ahead", "total"]].copy().reset_index(drop=True)
    audit["day"], audit["plan_asset"] = day, rules.plan_asset
    audit["symbol"] = [names[i] + "USDT" for i in rows.asset]
    audit["adverse"], audit["depth"], audit["age_us"] = adverse, depth, (rows.t.to_numpy()-now["f0"])*1000
    audit["wait_t"], audit["wait_age_us"] = wait, (wait-later["f0"])*1000
    audit["source_qty"], audit["first_qty"] = source, first
    audit["early_capacity"], audit["wait_capacity"] = early_cap, wait_cap
    audit["wait_px"] = wait_px
    for key, col in zip(("bid", "ask", "bid_size", "ask_size"), ("f2", "f3", "f4", "f5")):
        audit[key] = now[col]
    audit["old_cell"] = rows.cell.to_numpy()
    audit["old_maker_fee"], audit["old_taker_fee"] = old_maker, old_taker
    audit["maker_fee"], audit["taker_fee"] = rules.maker_fee, rules.taker_fee
    for key in old:
        audit["old_" + key] = old[key]

    def expand(x):
        full = np.zeros(len(rows), dtype=x.dtype)
        full[known] = x
        return full

    audit["size_block"] = "missing_plan"
    audit.loc[known, "size_block"] = sized.pop("size_block")
    for key, x in sized.items():
        audit[key] = expand(x)
    for key in ("step_lots", "base_atoms_per_lot"):
        audit[key] = expand(g[key])
    audit["block"] = exclusions(audit, limits["book_ttl_us"])
    active = audit.block.to_numpy() == "pass"
    args = rows, audit.parent.to_numpy(), audit.depth_ratio.to_numpy(), adverse
    audit["ratio_cell"] = np.where(active, cell(*args), -1)
    spare = (audit.depth_cap_lots > audit.executable_lots).to_numpy()
    audit["cell"] = np.where(active, cell(*args, spare=spare), -1)
    units = g["base_atoms_per_lot"]
    wait_min = minimum(g, wait_px[known]) * units / ATOMS
    # 等待动作若拿到过时的盘口，不发单。不能据此事后删除早挂候选。
    fresh = audit.wait_age_us.to_numpy() <= min(MAX_AGE_US, limits["book_ttl_us"])
    wait_first = np.where(fresh, first, 0.)
    q = np.where(active[known], sized["executable"], 0.)
    inputs = [x[known] for x in inputs]
    y = outcomes(q, source[known], wait_first[known], g["step_lots"]*units/ATOMS, wait_min,
                 *inputs, g["maker_fee"], g["taker_fee"])
    for key, x in y.items():
        audit[key] = expand(x)
    require(np.isfinite(audit.value).all() and (audit.b == (audit.both | audit.wrong)).all(),
            "invalid FIFO outcome")
    return audit
