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


def pricing_inputs(day, symbols, mapping, basis_min_periods, *, spot=True,
                   spot_min_periods=1, sip_bundle=None):
    """沿用行情发布表的原始序号、已核验等价单位和 Spot 优先级。"""
    targets = []
    for m in mapping:
        src = symbols["assets"][m["id"]]
        require(src["asset"] == m["asset"], "pricing asset index changed")
        target = {"asset": m["asset"]}
        if spot and src.get("spot"):
            # gen_symbols 已验证币种和单价。每份合约只使用一本盘口，XAU 优先 XAUT。
            target["spot"] = {"symbol": src["spot"][0], "scale": 1.0}
        targets.append(target)
    config = dict(day=day, symbols="symbols.json", online=True,
                  basis_min_periods=basis_min_periods, targets=targets)
    if any("spot" in t for t in targets):
        config["spot_min_periods"] = spot_min_periods
    extra = {}
    if sip_bundle is not None:
        release, routes, baselines = [
            json.loads((sip_bundle / name).read_bytes())
            for name in ("us.json", "mapping.json", "baselines.json")
        ]
        require(release["day"] == day and release["trained_through"] < day
                and release["config"]["enabled"] and not release["automatic_actions"],
                "invalid SIP day or mode")
        eligible = {r["symbol"] for r in release["roster"]
                    if r["reason"] == "eligible" and r["day"] == day}
        selected = {}
        for m in mapping:
            asset = m["asset"]
            group = routes["routes"].get(asset)
            if asset not in eligible or not group or not (group["peer"] or group["index"]):
                continue
            base = baselines.get(asset)
            require(base and base["symbol"] == asset and base["day"] == day
                    and base["peers"] == dict(m["peers"]) and base["horizon"] == "u16"
                    and base["status"] == "shadow" and len(base["history"]) == 5
                    and base["history"] == sorted(set(base["history"]))
                    and base["history"][-1] < day, "missing or invalid SIP baseline for " + asset)
            selected[asset] = base
        require(selected, "no eligible SIP targets")
        extra = {"sip-release.json": release, "sip-mapping.json": routes,
                 "sip-baselines.json": selected}
        config["us"] = dict(release="sip-release.json", mapping="sip-mapping.json",
                             baselines="sip-baselines.json")
    return config, extra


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
    p.add_argument("--no-spot", action="store_true", help="关闭 Binance Spot 定价增量")
    p.add_argument("--spot-min-periods", type=int, choices=range(1, 16), default=1,
                   help="Spot 最近 15 分钟的最少有效配对数，仍须成熟 256 条标签")
    p.add_argument("--sip-bundle", type=Path,
                   help="启用当日 SIP，目录含 us.json、mapping.json、baselines.json")
    p.add_argument("--execution-models", type=Path, help="分所执行模型，省略应用开关时只记分")
    p.add_argument("--decision-plan", type=Path, help="盘前成交、IVP、排队和动作表")
    p.add_argument("--spread-plan", type=Path, help="盘前五日分所时段表，缺表使用盘中状态")
    p.add_argument("--apply-execution-models", action="store_true",
                   help="在会话内应用执行评分与整组反向估值。此参数不授予交易权限")
    for flag in ("symbols", "fees", "specs", "output"):
        p.add_argument("--" + flag, type=Path, required=True)
    a = p.parse_args()
    os.umask(0o077)
    run = time.time_ns() // 1000
    symbols = json.loads(a.symbols.read_bytes())
    data = prepare(a.day, symbols, json.loads(a.fees.read_bytes()), json.loads(a.specs.read_bytes()), run)
    config, extra = pricing_inputs(a.day, symbols, data["mapping"], a.basis_min_periods,
                                   spot=not a.no_spot, spot_min_periods=a.spot_min_periods,
                                   sip_bundle=a.sip_bundle)
    profile = None
    if a.execution_models:
        profile = a.execution_models.read_bytes()
        require(json.loads(profile)["train_end"] < a.day, "execution model overlaps trial")
    require(not a.apply_execution_models or profile is not None, "missing execution model profile")
    data["apply_execution_models"] = a.apply_execution_models
    spread = None
    if a.decision_plan:
        decisions = a.decision_plan.read_bytes()
        require(profile is not None and json.loads(decisions)["day"] == a.day, "decision plan date mismatch")
    if a.spread_plan:
        from spread_plan import validate_days
        require(profile is not None, "spread plan requires execution models")
        spread = a.spread_plan.read_bytes()
        table = json.loads(spread)
        require(table["day"] == a.day, "spread plan date mismatch")
        validate_days(a.day, table["history_days"])
        roster = {x["symbol"] for x in data["plan"]["assets"]}
        require(all(w["symbol"] in roster for w in table["windows"]), "spread plan roster mismatch")
    a.output.mkdir(mode=0o700, exist_ok=False)
    if a.decision_plan:
        (a.output / "decision-plan.json").write_bytes(decisions)
    if spread is not None:
        (a.output / "spread-plan.json").write_bytes(spread)
    if profile is not None:
        (a.output / "execution-models.json").write_bytes(profile)
    for source, name in [
        (a.symbols, "symbols.json"),
        (a.fees, "fees.json"),
        (HERE / "rate_limits.json", "rate_limits.json"),
    ]:
        shutil.copyfile(source, a.output / name)
    for name, obj in (("session.json", data), ("online.json", config), *extra.items()):
        (a.output / name).write_text(json.dumps(obj, allow_nan=False))
    (a.output / "run.id").write_text(str(run) + "\n")
    print(len(data["mapping"]), "instruments,", sum("spot" in t for t in config["targets"]),
          "Spot,", len(extra.get("sip-baselines.json", {})), "SIP, no trading permission")


if __name__ == "__main__":
    main()
