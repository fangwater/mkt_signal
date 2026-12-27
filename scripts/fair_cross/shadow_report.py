"""核对两次同源 Shadow 的 FCK、时钟、定价分项、名义量和订单终态。仅输出汇总。"""

import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from statistics import median

from attribution import VENUES, near, read_lines, require, unpack


def audit(path):
    active = {}
    stats = {}
    comparison = []
    for row in read_lines(path):
        require(not stats and row["mode"] == "shadow", "unexpected trailing data")
        if row.get("complete"):
            stats = row
            continue
        a = row["intent"]
        k = a["key"]
        require(
            row["simulated_ack"]
            and row["fills"] == 0
            and k["source"] == 2
            and k["role"] == "entry"
            and k == unpack(bytes.fromhex(row["from_key"]))
            and k["venue"] < 2,
            "invalid Shadow attribution",
        )
        frame = row["evidence"]
        at = k["time_us"]
        require(
            frame["decision_us"] <= at
            and (not frame["from_book"] or frame["decision_us"] == at),
            "future evidence",
        )
        op = k["action"]
        if op == "place":
            require(
                k["order"] not in active and k["decision"] == k["opened_by"],
                "duplicate entry",
            )
            active[k["order"]] = (k["decision"], k["venue"], row["symbol"], k["side"])
        require(
            active.get(k["order"])
            == (k["opened_by"], k["venue"], row["symbol"], k["side"]),
            "unowned action",
        )
        if op == "cancel":
            del active[k["order"]]
        if op in ("place", "amend"):
            require(
                frame["from_book"]
                and all(
                    0 <= at - frame[v]["source_us"] <= 500000
                    for v in ("local", "binance")
                ),
                "stale quote",
            )
            require(
                a["test"]["failed"] == 0 and a["price"] == a["test"]["touch"],
                "invalid entry edge",
            )
        if op == "place":
            require(
                near(row["wire"]["native_qty"] * 1e8, a["sizing"]["native_atoms"])
                and row["wire"]["time_in_force"] == ("post_only", "poc")[k["venue"]],
                "native order mismatch",
            )
        if (
            frame["terms_bp"] is not None
            and a["test"] is not None
            and frame["basis_bp"] is not None
        ):
            b = frame["binance"]
            require(len(frame["terms_bp"]) == 14, "missing terms")
            fair = (
                0.5
                * (b["bid"] + b["ask"])
                * (
                    1
                    + 1e-4
                    * (max(-10, min(10, sum(frame["terms_bp"]))) + frame["basis_bp"])
                )
            )
            require(near(fair, a["test"]["fair"]), "factor attribution mismatch")
        # OrderManager 在每次进程启动时产生不同的订单号，先逐单校验再用 opened_by 比对。
        del k["order"], row["from_key"]
        comparison.append(row)
    require(
        stats.get("complete")
        and stats["trading"] is False
        and not active
        and stats["fills"] == 0
        and stats["acks"] == len(comparison)
        and stats["final_reserved"] == 0,
        "unfinished shadow",
    )
    for r in comparison:
        require(r["intent"]["key"]["run"] == stats["run"], "run mismatch")
    return stats, comparison


def summarize(summary, rows):
    by_asset = summary["by_asset"]
    out = {k: v for k, v in summary.items() if k != "by_asset"}
    out["assets"] = len(by_asset)
    for k, val in next(iter(by_asset.values())).items():
        for idx, suffix in (
            enumerate(VENUES[:2]) if isinstance(val, list) else [(None, "")]
        ):
            counts = [s[k][idx] if suffix else s[k] for s in by_asset.values()]
            out["_".join(filter(None, [suffix, k]))] = {
                "count": sum(counts),
                "symbols": sum(n > 0 for n in counts),
            }
    seen = Counter()
    why = Counter()
    opened = {}
    notional = []
    lifetimes = []
    for r in rows:
        a = r["intent"]
        k = a["key"]
        op = k["action"]
        name = "shutdown_cancel" if r["shutdown"] else op
        seen[r["symbol"], k["venue"], name] += 1
        if op == "place":
            opened[k["decision"]] = k["time_us"]
            notional.append(a["price"] * a["sizing"]["base_atoms"] / 1e8)
        if op == "cancel":
            why[
                a["sizing"]["limit"] if k["primary"] == "risk_stop" else k["primary"]
            ] += 1
            lifetimes.append((k["time_us"] - opened[k["opened_by"]]) / 1000)
    for name, asset in by_asset.items():
        for v in range(2):
            for op in ("place", "amend", "cancel", "shutdown_cancel"):
                require(
                    seen[name + "USDT", v, op] == asset[op][v], "action totals mismatch"
                )
    out["cancel_reason"] = dict(why)
    for name, vals in (("entry_notional", notional), ("lifetime_ms", lifetimes)):
        if vals:
            out[name] = {"min": min(vals), "median": median(vals), "max": max(vals)}
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for flag in ("actions", "repeat", "output"):
        p.add_argument("--" + flag, type=Path, required=True)
    args = p.parse_args()
    a, rows = audit(args.actions)
    require(
        (a, rows) == audit(args.repeat), "non-reproducible action, evidence or result"
    )
    report = summarize(a, rows)
    args.output.mkdir(exist_ok=False)
    (args.output / "summary.json").write_text(
        json.dumps(report, indent=2, allow_nan=False) + "\n"
    )
    with (args.output / "coverage.csv").open("w", newline="") as f:
        w = csv.writer(f)
        for i, (name, d) in enumerate(sorted(a["by_asset"].items())):
            record = {}
            for k, v in d.items():
                if isinstance(v, list):
                    for venue, value in zip(VENUES[:2], v, strict=True):
                        record[venue + "_" + k] = value
                else:
                    record[k] = v
            if i == 0:
                w.writerow(["asset", *record])
            w.writerow([name, *record.values()])
    print(len(rows), "matched actions, zero final reservations")


if __name__ == "__main__":
    main()
