"""限时测试的盘前计划。只生成交易规格与风险上界，不能生成账户核验或授权。"""

import argparse
import json
import os
import shutil
import time
import math
from pathlib import Path

from shadow_plan import HERE, require, trial_budget, universe


def prepare(day, symbols, fees, rules, run):
    cfg = trial_budget()
    # 账户快照的覆盖终点只在离线回放用。实盘由 AccountRisk、私报和查单驱动。
    cfg["limits"].pop("reconcile_ttl_us", None)
    start, stop, assets, mapping = universe(day, symbols, fees, rules, cfg)
    # 三所下一次结算按各自的时钟取值。启用路由缺字段时拒绝生成试跑包。
    lookup = [
        {q["symbol"]: q for q in rules["bg_funding"]},
        {q["name"]: q for q in rules["gt_contracts"]},
        {q["symbol"]: q for q in rules["bn_funding"]},
    ]
    for a in assets:
        for i, (v, rate, ts, factor) in enumerate(
            (
                ("bitget", "fundingRate", "nextUpdate", 1000),
                ("gate", "funding_rate", "funding_next_apply", 1000000),
                ("binance_rx", "lastFundingRate", "nextFundingTime", 1000),
            )
        ):
            if not a["contracts"][i]["enabled"]:
                continue
            name = (
                a["symbol"] if i == 2 else fees["by_symbol"][a["symbol"]][v]["symbol"]
            )
            r = lookup[i].get(name)
            require(
                r and r.get(ts) and r.get(rate) not in (None, ""),
                "missing funding for enabled contract",
            )
            bp = float(r[rate]) * 10000
            require(math.isfinite(bp) and abs(bp) < 10000, "invalid funding rate")
            a["contracts"][i]["funding"] = {
                "rate_bp": bp,
                "next_us": int(r[ts]) * factor,
            }
    require(0 < run < 2**63 and start < stop, "invalid run")
    return {
        "kind": "bounded_trial",
        "day": day,
        "run": run,
        "fee_as_of": fees["as_of_utc"],
        "mapping": mapping,
        "plan": {"limits": cfg["limits"], "assets": assets},
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--day", required=True)
    p.add_argument(
        "--basis-min-periods",
        type=int,
        choices=range(1, 16),
        default=1,
        help="测试首个有效配对分钟即可开始预热 Fast Basis。12 可复现常规门槛",
    )
    for flag in ("symbols", "fees", "specs", "output"):
        p.add_argument("--" + flag, type=Path, required=True)
    a = p.parse_args()
    os.umask(0o077)
    run = time.time_ns() // 1000
    data = prepare(
        a.day, *[json.loads(f.read_bytes()) for f in (a.symbols, a.fees, a.specs)], run
    )
    a.output.mkdir(mode=0o700, exist_ok=False)
    for source, name in [
        (a.symbols, "symbols.json"),
        (a.fees, "fees.json"),
        (HERE / "rate_limits.json", "rate_limits.json"),
    ]:
        shutil.copyfile(source, a.output / name)
    config = {
        "day": a.day,
        "symbols": "symbols.json",
        "online": True,
        "basis_min_periods": a.basis_min_periods,
        "targets": [{"asset": x["asset"]} for x in data["mapping"]],
    }
    for name, obj in (("session.json", data), ("online.json", config)):
        (a.output / name).write_text(json.dumps(obj, allow_nan=False))
    (a.output / "run.id").write_text(str(run) + "\n")
    print(len(data["mapping"]), "instruments, no account or trading permission")


if __name__ == "__main__":
    main()
