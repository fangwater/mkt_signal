"""用独立算式复核分所估值，逐字段比较 Shadow。只写聚合，不输出订单号。"""
import argparse
from collections import Counter
import json
from pathlib import Path

import numpy as np

from attribution import unpack, require
from fit_execution import posterior, BINS


def load(path):
    with path.open() as handle:
        return list(map(json.loads, handle))


def canonical(rows):
    owners, scope = {}, {}
    for r in rows:
        a = r["intent"]
        key = a["key"]
        require(unpack(bytes.fromhex(r["from_key"])) == key, "invalid key")
        owner = key["order"] >> 32
        require(owners.setdefault(key["asset"], owner) == owner, "owner changed")
        require(scope.setdefault(owner, key["asset"]) == key["asset"], "shared owner")
        # 每次进程启动会重新分配 owner。保留订单低 32 位及其余 60 字节。
        key["order"] &= 0xffffffff
        r["from_key"] = r["from_key"][:56] + "00000000" + r["from_key"][64:]
        a.pop("execution", None)
        # 只移除诊断列。价格失败位、报撤原因、库存数量和两腿权限仍须完全相同。
        a["pair"].pop("spread", None)
        a["pair"].pop("round_trip", None)
    return rows


def measure(data, profile, shadow):
    out = {}
    for v, name in enumerate(("bitget", "gate")):
        features, bins, truth, amounts = [], [], [], []
        ready = toxic = 0
        for row in data:
            if not shadow and (row.get("event") != "intent" or not row["delivered"]):
                continue
            a = row["intent"]
            key, t = a["key"], a["test"]
            if key["venue"] != v or key["action"] != "place" or a["pair"]["action"] != "build":
                continue
            s = key["side"]
            e = row["evidence"]
            b, q = ((e["binance"], e["local"]) if shadow else
                    (e["price"]["bn"], e["price"][name]["quote"]))
            def width(z):
                return 2e4*(z["ask"]-z["bid"])/(z["ask"]+z["bid"])
            imb = abs((b["bid_size"]-b["ask_size"])/(b["bid_size"]+b["ask_size"]))
            qty = a["sizing"]["base_atoms"]*1e-8
            features.append([width(q), width(b), b["bid_size" if s>0 else "ask_size"]/qty,
                             (key["time_us"]-b["source_us"])*.001, .5*imb*width(b)])
            bins.append(t["hedge_bp"])
            if shadow:
                ex = a["execution"]
                require(abs(ex["qty"]-qty) < 1e-9, "quantity drift")
                g = ex["protection"]
                truth.append([g["cover"], g["tail"], g["incomplete"]])
                amounts.append([g["net_bp"], g["optimistic_bp"]])
                touch = (ex["transmission"] or {}).get("touch_bp")
            else:
                # 实盘存档只含当次伴随报价。没有连续流时禁止虚构缓存的系数。
                leg = e["price"][name]
                z = next((p for p in (leg.get("transmission") or [])
                          if p and p["horizon_ms"] == profile[name]["horizon_ms"]
                          and p["effective_n"] >= 256 and p["coherent"]), None)
                touch = z["bid" if s>0 else "ask"]["online_bp"] if z else None
            if touch is not None:
                ready += 1
                toxic += int(s*touch<0 and t["local_bp"]+s*touch<=t["buffer_bp"])
        if not features:
            out[name] = {"builds": 0}
            continue
        g = {k: np.array(v) for k, v in profile[name]["gmm"].items()}
        weights = posterior(np.log1p(np.array(features)), g)
        idx = np.searchsorted(BINS, bins, side="right")
        pr = (g["rates"][idx]*weights[:, :, None]).sum(1)
        matched = weights*(1-g["rates"][idx, :, 2])
        den = matched.sum(1)
        ok = (g["days"][idx]>=5) & (den>1e-8)
        values = np.column_stack([(matched*g[col][idx]).sum(1)/den.clip(1e-8)
                                  for col in ("net_bp", "optimistic_bp")])
        z = dict(builds=len(features), edge_bins=np.bincount(idx, minlength=4).tolist(),
                 supported=int(sum(ok)), transmission=ready, adverse_touch=toxic,
                 poor_coverage=int(sum(ok & (values[:, 1]<0))))
        if truth:
            z["max_probability_difference"] = float(abs(pr-np.array(truth)).max())
            observed = np.array(amounts, dtype=float)
            require(np.array_equal(np.isfinite(observed), np.column_stack([ok, ok])), "null drift")
            z["max_value_difference_bp"] = float(abs(values[ok]-observed[ok]).max(initial=0))
            require(max(z["max_probability_difference"], z["max_value_difference_bp"]) < 1e-9,
                    "Rust/Python discrepancy")
        out[name] = z
    return out


def compare_bins(folder, report, profile):
    """同一 RX 面板和同一删日规则，仅拿掉 GMM 状态。"""
    def load_days(days):
        frames = []
        for i, d in enumerate(days):
            x = np.load(folder/(d+".npy"), allow_pickle=False)
            f = x[x[:, 2] == 1]
            frames.append(np.column_stack([f, np.full(len(f), i)]))
        return np.concatenate(frames)
    from fit_execution import retention_by_day
    train = load_days(report["train"])
    valid = load_days(report["validation"])
    results = {}
    for v, n in enumerate(("bitget", "gate")):
        t, h = train[train[:, 0] == v], valid[valid[:, 0] == v]
        parent = []
        for j in range(4):
            fit = t[np.searchsorted(BINS, t[:, 4], side="right") == j]
            _, optimistic, _, nd = retention_by_day(np.full((len(fit), 3), 1/3), fit[:, 3], fit[:, -1])
            parent.append(bool(nd >= 5 and optimistic[0] < 0))
        g = {k: np.array(v) for k, v in profile[n]["gmm"].items()}
        weights = posterior(np.log1p(h[:, 5:10]), g)
        idx = np.searchsorted(BINS, h[:, 4], side="right")
        matched = weights*(1-g["rates"][idx, :, 2])
        gmm = (g["days"][idx] >= 5) & (matched.sum(1) > 1e-8) & ((matched*g["optimistic_bp"][idx]).sum(1) < 0)
        edge = np.array(parent)[idx]
        require(int(gmm.sum()) == report[n]["gmm"]["veto"], "validation mismatch")
        results[n] = dict(negative_bins=parent, n=len(edge), gmm=int(gmm.sum()),
                          by_edge=int(edge.sum()), changed=int(sum(edge != gmm)))
    return results


def transmission(log, clocks):
    """按实际打过分的 bid/ask 样本汇总，绝不对标的 RMSE 做算术平均。"""
    data = []
    with log.open() as f:
        for line in f:
            if '"summary"' in line and '"models"' in line:
                data.append(json.loads(line[line.index("{"):])["models"])
    require(data, "empty pricing audit")
    result = {}
    for venue, clock in clocks.items():
        result[venue] = {}
        for h in (clock["horizon_ms"], clock["stress_horizon_ms"]):
            if h is None:
                continue
            rows = [v for m in data for v in (m[venue] or []) if v["horizon_ms"] == h]
            require(rows, "missing venue scores")
            out = {}
            for k in ("bid", "ask"):
                total = sum(v[k]["n"] for v in rows)
                out[k] = {"n": total, "moved": sum(v[k]["moved"] for v in rows)}
                for model in ("unchanged", "reference", "online"):
                    out[k][model] = (sum(v[k][model]["sse"] for v in rows) / total)**.5 if total else None
            result[venue][h] = out
    return result


def run(args):
    profile = json.loads(args.profile.read_text())
    results = {}
    for mode in ("off", "observe", "apply"):
        d = load(args.folder/(mode+".jsonl"))
        end = d.pop()
        require(end["complete"] and not end["trading"] and end["fills"] == 0
                and end["final_reserved"] == 0 and end["acks"] == len(d), "unsealed shadow")
        out = dict(actions=Counter(r["intent"]["key"]["action"] for r in d))
        if mode == "off":
            base = canonical(d)
        else:
            if mode == "observe":
                require(all(not (r["intent"].get("execution") or {}).get("applied") and
                            not (r["intent"]["pair"].get("round_trip") or {}).get("applied")
                            for r in d), "observational scoring applied")
            out.update(signals=measure(d, profile, True), stats=end["execution_models"])
            out["same_after_normalizing_owner"] = canonical(d) == base
            require(mode == "apply" or out["same_after_normalizing_owner"], "shadow changed orders")
        results[mode] = out
    if args.archive:
        archive = []
        for path in args.archive:
            rows = load(path)
            from trial_latency import analyze
            analyze(rows)
            archive.extend(rows)
        results["archived_initial_places"] = measure(archive, profile, False)
    if args.panel:
        report = json.loads((args.folder/"validation.json").read_text())
        results["bin_comparison"] = compare_bins(args.panel, report, profile)
    if args.market_log:
        report = json.loads((args.folder/"validation.json").read_text())
        results["transmission_rmse_bp"] = transmission(args.market_log, {n: report[n] for n in ("bitget", "gate")})
    return results


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("profile", type=Path)
    cli.add_argument("folder", type=Path)
    cli.add_argument("--panel", type=Path)
    cli.add_argument("--market-log", type=Path)
    cli.add_argument("archive", type=Path, nargs="*")
    print(json.dumps(run(cli.parse_args()), ensure_ascii=False, indent=2, allow_nan=False))
