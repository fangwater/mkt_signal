"""从归档撮合账本提取 RX 成交条件样本。只读历史文件，不调用交易接口。"""
import argparse
import hashlib
import json
from multiprocessing import get_context
from pathlib import Path

import numpy as np

ORDER = np.dtype([(k, t) for t, names in (
    ("<i4", "id asset v side role sent arrive ack cancel cancel_at reason terminal done report bn_t venue_t"),
    ("<f8", "limit qty fair margin initial_ahead remaining_margin"),
    ("<f4", "local peer external prob cancel_local cancel_peer cancel_external cancel_prob"),
) for k in names.split()])
FILL = np.dtype([(k, t) for t, names in (
    ("<i4", "id asset v side role t report mechanism"),
    ("<f8", "price qty fee source_price source_qty"),
) for k in names.split()])
BOOK = np.dtype("<i4,<i4,<f8,<f8,<f8,<f8")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def outcomes(fills, purpose):
    """按标的在撮合时钟 FIFO 配对。只标记开出方向风险的首笔，未配数量单列。"""
    clock = fills["t"].astype("i8") * 2 + ((fills["v"] == 2) & (fills["role"] != 0))
    f = fills[np.argsort(clock, kind="stable")]
    clock.sort()
    n = len(f)
    opens = (f["role"] == 0) & (f["v"] < 2) & (purpose[f["id"] - 1] == 0)
    first = np.unique(f["id"], return_index=True)[1]
    keep = np.zeros(n, bool)
    keep[first] = opens[first] & (clock[first] < (86400000 - 5000) * 2)
    units = np.rint(f["qty"] * 1e8).astype("i8")
    require((units > 0).all() and np.max(abs(units / 1e8 - f["qty"])) < 1.e-8, "invalid lot")
    matched = np.zeros(n, "i8")
    opened = np.zeros(n, "i8")
    gain = np.zeros(n)
    for asset in np.unique(f["asset"][keep]):
        idx = np.flatnonzero(f["asset"] == asset)
        buys = idx[f["side"][idx] == 1]
        sells = idx[f["side"][idx] == -1]
        # 每个区间只消耗一份真实模拟成交量，尾部未配数量用末端哨兵标记。
        b, a = units[buys].cumsum(), units[sells].cumsum()
        ends = np.union1d(b, a)
        qty = np.diff(ends, prepend=0)
        x = np.r_[buys, n][b.searchsorted(ends)]
        y = np.r_[sells, n][a.searchsorted(ends)]
        i, j = np.minimum(x, y), np.maximum(x, y)
        np.add.at(opened, i, qty)
        mask = keep[i] & (j < n)
        i, j, qty = i[mask], j[mask], qty[mask]
        # RX 必须在首腿成交回报后成交。非 RX、跨时距、未配均不能冒充成功。
        ok = ((f["v"][j] == 2) & (clock[j] >= 2 * f["report"][i])
              & (clock[j] - clock[i] <= 10000)
              & (((f["role"][j] == 0) & (purpose[f["id"][j] - 1] == 2)) | (f["role"][j] == 2)))
        i, j, qty = i[ok], j[ok], qty[ok]
        ratio = f["price"][j] / f["price"][i]
        rx_fee = np.where(f["role"][j] == 0, -0.20, 0.88)
        g = 1e4 * f["side"][i] * (ratio - 1) + 0.50 - rx_fee * ratio
        np.add.at(matched, i, qty)
        np.add.at(gain, i, qty * g)
    i = np.flatnonzero(keep & (opened == units))
    complete = matched[i] == units[i]
    return f["id"][i] - 1, np.where(complete, gain[i] / units[i], np.nan)


def levels(path, times):
    q = np.memmap(path, dtype=BOOK, mode="r")
    idx = np.searchsorted(q["f0"], times, side="right") - 1
    b = q[idx]
    require((idx >= 0).all() and np.array_equal(b["f0"], times), "L1 source clock mismatch")
    return b


def day(args):
    root, out, date = args
    path = root / "fair-maker/M1LR" / date
    tape = root / "fair-turnover/gross3"
    verify = json.loads((path / "ok.json").read_text())["files"]
    for name in ("orders.bin", "fills.bin", "purpose.bin"):
        with (path / name).open("rb") as handle:
            require(hashlib.file_digest(handle, "sha256").hexdigest() == verify[name], "ledger digest")
    require((path / "clock.txt").read_text().split() == "5 3 2 6 2 2 8 4 7 10 10 2".split(), "clock profile")
    names = json.loads((tape / "live" / date / "release.json").read_text())["names"]
    o = np.memmap(path / "orders.bin", dtype=ORDER, mode="r")
    purpose = np.fromfile(path / "purpose.bin", dtype="u1")
    f = np.fromfile(path / "fills.bin", dtype=FILL)
    require(len(purpose) == len(o) and np.array_equal(o["id"][f["id"] - 1], f["id"]), "bad ledger keys")
    ids, margin = outcomes(f, purpose)
    # 无监督部分按固定步长采样所有报价，不因后来成交而多抽一份。
    sample = np.arange(0, len(o), 128)
    sample = sample[(o["role"][sample] == 0) & (o["v"][sample] < 2) & (purpose[sample] == 0)]
    keys = np.union1d(sample, ids)
    rows = o[keys]
    label = np.full(len(keys), np.nan)
    label[keys.searchsorted(ids)] = margin
    result = []
    for v in (0, 1):
        selected = ((rows["v"] == v) & (rows["sent"] - rows["bn_t"] <= 500)
                    & (rows["sent"] - rows["venue_t"] <= 500))
        for a in np.unique(rows["asset"][selected]):
            idx = np.flatnonzero(selected & (rows["asset"] == a))
            r = rows[idx]
            base = tape / "tape" / date
            b = levels(base / (names[a] + ".0.q"), r["bn_t"])
            l = levels(base / (names[a] + f".{v+1}.q"), r["venue_t"])
            side = r["side"]
            require((r["sent"] >= r["bn_t"]).all() and (r["sent"] >= r["venue_t"]).all(), "lookahead")
            require(np.allclose(np.where(side > 0, l["f2"], l["f3"]), r["limit"], atol=1.e-8, rtol=0), "off touch")
            w = lambda x: 2.e4 * (x["f3"] - x["f2"]) / (x["f2"] + x["f3"])
            cover = np.where(side > 0, b["f4"], b["f5"]) / r["qty"]
            micro = 0.5 * w(b) * abs(b["f4"] - b["f5"]) / (b["f4"] + b["f5"])
            edge = np.where(side > 0, b["f3"], b["f2"]) / r["limit"]
            edge = side * 1e4 * (edge - 1.) + 0.5 + 0.2 * edge
            result.append(np.column_stack((np.full(len(r), v), np.isin(keys[idx], sample),
                                            np.isin(keys[idx], ids), label[idx], edge,
                                            w(l), w(b), cover, r["sent"] - r["bn_t"], micro)))
    z = np.concatenate(result)
    require(np.isfinite(z[:, 4:]).all() and (z[:, 5:] >= 0).all(), "invalid inputs")
    np.save(out / (date + ".npy"), z)
    return date, len(z), int(z[:, 2].sum()), int(np.isfinite(z[:, 3]).sum())


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("data", type=Path)
    cli.add_argument("output", type=Path)
    cli.add_argument("--workers", type=int, default=4)
    cli.add_argument("--date", action="append")
    a = cli.parse_args()
    a.output.mkdir(parents=True, exist_ok=True)
    dates = a.date or sorted(p.name for p in (a.data / "fair-maker/M1LR").glob("20??-??-??"))
    with get_context("spawn").Pool(a.workers) as pool:
        for record in pool.imap(day, [(a.data, a.output, d) for d in dates]):
            print(*record, flush=True)
