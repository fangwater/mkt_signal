"""盘前预算的离线验算。只读发行表，不加载信号、私报或交易服务。"""
import argparse
import csv
import json
import subprocess
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
REFERENCE = HERE/"sizing_reference.json"
AUDIT = HERE.parents[1]/"target/debug/examples/sizing_audit"


def empty_accounts(cash, ts, reconcile_ttl_us):
    """合成零仓、零债务。零 MM 已核验仅适用于明确构造的空仓测试。"""
    accounts = []
    modes = [dict(mode="BitgetUTA", effective_equity=cash[0]), dict(mode="GateUA", r_percent=0),
             dict(mode="BinanceRXPM", uni_mmr=0)]
    for e, native in zip(cash, modes, strict=True):
        accounts.append(dict(ts_us=ts, reconciled_us=ts, ws_healthy=True, recovery_ready=True,
            native=native, verified_one_way=True, equity=e, collateral=e,
            available=e, maintenance=0, zero_mm_verified=True, other_gross=0, stress=0, extra_debit=0,
            max_gross=3*e, max_leverage=3, open_above=1.5, liquidate_at=1.05, warning=False,
            takeover=False, buy_open=True, sell_open=True, reduce=True))
    return dict(ts_us=ts, valid_until_us=ts+reconcile_ttl_us, fill_seq=0, reconciled=True,
                transfer_pending=False, accounts=accounts)


def batch(cfg, day, rows, published=False):
    """逐标的独立试算，再按发行表顺序模拟同一时刻全部同向报单。"""
    t = (date.fromisoformat(day)-date(1970, 1, 1)).days*86_400_000_000
    cash = cfg["balances"]
    limits = cfg["limits"].copy()
    if published:
        # 只用这一组核对原已发布 unit。新预算不继承当时的本金。
        limits.update(capital=200_000, leverage=3)
        cash = [32_000, 84_000, 84_000]
    assets, orders, books = [], [], []
    for i, r in enumerate(rows):
        step = Decimal(r["step"])
        atoms = int(step*10**8)
        cap = int(Decimal(r["cap"])/step)
        if Decimal(atoms) != step*10**8 or cap < 1:
            raise ValueError("invalid step or cap")
        # 发行表无各所原生张数，本实验统一用标的数量，绝不作实盘规格。
        c = dict(cfg["synthetic_contract"], enabled=True, native_atoms_per_lot=atoms,
                 native_step_atoms=atoms, min_lots=1, max_order_lots=cap,
                 max_inventory_lots=cap, buy_open=True, sell_open=True)
        px = float(r["prior"])
        assets.append(dict(symbol=r["symbol"]+"USDT", base_atoms_per_lot=atoms, mark_floor=px,
            base_quantity=float(r["base"]), reference_gross=600_000/float(r["scale"]),
            unit_cap_lots=cap, max_gross_fraction=cfg["symbol_gross_fraction"],
            initial_positions=[0, 0, 0], valid_from_us=t, valid_until_us=t+86_400_000_000-1,
            contracts=[c]*3))
        # 合成足量一档，重点检查本金、库存和账户限额。无真实买卖意图。
        bid = px*0.9999
        books.append([dict(source_us=t, bid=bid, ask=px, bid_size=1e7, ask_size=1e7)]*3)
        orders.append(dict(asset=i, venue=i % 2, side=1, price=bid, lots=cap))
    return dict(now_us=t, plan=dict(limits=limits, assets=assets), orders=orders, books=books,
                frame=empty_accounts(cash, t, limits["reconcile_ttl_us"]))


def verify(path, cfg, binary=AUDIT):
    groups = defaultdict(list)
    with path.open() as f:
        for r in csv.DictReader(f):
            groups[r["day"]].append(r)
    if not groups:
        raise ValueError("empty units")
    records, peaks, limits, stress = [], [], Counter(), Counter()
    for day, rows in sorted(groups.items()):
        payload = "".join(json.dumps(batch(cfg, day, rows, mode))+"\n" for mode in [True, False])
        result = subprocess.run([binary], input=payload, text=True, stdout=subprocess.PIPE, check=True)
        old, new = map(json.loads, result.stdout.splitlines())
        capital = min(sum(cfg["balances"]), cfg["limits"]["capital"])
        if new["released_gross"] != 0 or new["gross"] > capital*cfg["limits"]["leverage"]:
            raise ValueError("portfolio overrun or leaked reservation")
        peaks.append(new["gross"])
        for r, baseline, trial in zip(rows, old["orders"], new["orders"], strict=True):
            d, joint = trial["isolated"], trial["sizing"]
            step = Decimal(r["step"])
            if baseline["isolated"]["unit_lots"]*step != Decimal(r["unit"]):
                raise ValueError(("published unit mismatch", day, r["symbol"]))
            if not 0 <= joint["lots"] <= d["lots"] <= min(d["unit_lots"], d["entry_cap_lots"]):
                raise ValueError(("size bounds", day, r["symbol"]))
            limits[d["limit"]] += 1
            stress[joint["limit"]] += 1
            records.append(dict(day=day, symbol=r["symbol"], step=step, prior=r["prior"],
                unit=d["unit_lots"]*step, slice=d["slice_lots"]*step, isolated=d["lots"]*step,
                nominal=round(d["lots"]*d["notional_per_lot"], 6), bound=d["limit"],
                simultaneous=joint["lots"]*step, simultaneous_bound=joint["limit"]))
    values = [x["nominal"] for x in records if x["nominal"] > 0]
    return dict(days=len(peaks), assets=len({r["symbol"] for r in records}), verified=len(records),
        balances=cfg["balances"], capital=capital, isolated_limits=limits,
        positive=len(values), median_positive=median(values) if values else None,
        max_nominal=max(values, default=0), simultaneous_limits=stress,
        simultaneous_max_gross=max(peaks), gross_after_cancel=0), records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("units", type=Path)
    parser.add_argument("--config", type=Path, default=REFERENCE)
    parser.add_argument("--csv", type=Path)
    args = parser.parse_args()
    summary, records = verify(args.units, json.loads(args.config.read_text()))
    print(json.dumps(summary, indent=2))
    if args.csv:
        with args.csv.open("x", newline="") as f:
            out = csv.DictWriter(f, fieldnames=list(records[0]), lineterminator="\n")
            out.writeheader()
            out.writerows(records)


if __name__ == "__main__":
    main()
