"""只创建 Shadow 计划。空仓 GET 核验有过期时钟，不能把面板快照当作授权。"""

import argparse
import datetime as dt
import itertools
import json
import math
import os
from decimal import ROUND_CEILING
from decimal import Decimal as D
from pathlib import Path

HERE = Path(__file__).parent
ATOM = 100_000_000


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def positive(x):
    d = D(str(x))
    require(d.is_finite() and d > 0, "invalid contract number")
    return d


def atoms(d):
    x = positive(d) * ATOM
    require(int(x) == x, "unsupported precision")
    return int(x)


def trial_budget():
    """限时实单与离线对照复用同一套定量参数，独立于常规回放的默认切片。"""
    cfg = json.loads((HERE / "sizing_reference.json").read_text())
    # 仅试跑调整切片。参考资金 6000 × 单标的 1% × 75% = 45，到场后只可缩量。
    cfg["limits"]["slice_fraction"] = 0.75
    # 采用全额名义的 IM、MM 压力上界，不把回放中的假设档位带到试跑。
    cfg["synthetic_contract"] = {
        "im_rate": 1.0,
        "mm_rate": 1.0,
        "basis_stress_bp": 25.0,
        "exit_cost_bp": 10.0,
        "loss_rate": 0.001,
    }
    return cfg


def frame(s, ttl):
    now = s["observed_us"]
    start = min(s["started_us"], s["gate_refresh_us"])
    require(
        s["kind"] == "flat_shadow"
        and 0 <= now - start <= 15_000_000
        and max(s["started_us"], s["gate_refresh_us"]) <= now
        and now - start < ttl <= 60_000_000,
        "invalid read window",
    )
    balances = s["accounts"]
    require(
        [a["venue"] for a in balances] == ["bitget", "gate", "binance_rx"],
        "wrong account scopes",
    )
    modes = [
        {"mode": "BitgetUTA", "effective_equity": balances[0]["collateral"]},
        {"mode": "GateUA", "r_percent": 0},
        {"mode": "BinanceRXPM", "uni_mmr": 0},
    ]
    rows = []
    for a, m in zip(balances, modes, strict=True):
        e, c, f = [float(positive(a[k])) for k in ("equity", "collateral", "available")]
        # 仅演练账户。WS 健康、交易权限和零发生额均为显式假设，不用于生产开仓。
        rows.append(
            {
                "ts_us": now,
                "reconciled_us": start,
                "ws_healthy": True,
                "recovery_ready": True,
                "native": m,
                "verified_one_way": True,
                "equity": e,
                "collateral": c,
                "available": f,
                "maintenance": 0,
                "zero_mm_verified": True,
                "other_gross": 0,
                "stress": 0,
                "extra_debit": 0,
                "max_gross": e * 3,
                "max_leverage": 3,
                "open_above": 2,
                "liquidate_at": 1.05,
                "warning": False,
                "takeover": False,
                "buy_open": True,
                "sell_open": True,
                "reduce": True,
            }
        )
    return {
        "ts_us": now,
        "valid_until_us": start + ttl,
        "fill_seq": 0,
        "reconciled": True,
        "transfer_pending": False,
        "accounts": rows,
    }


def unique(rows, key):
    result = {r[key]: r for r in rows}
    require(len(result) == len(rows), "ambiguous contracts")
    return result


def rx_small_ioc(r):
    """2026-12-29 RX WS 实测仅覆盖 XAU 多头整仓平卖，合约规格变化即关闭。"""
    if (
        r["sym"] == "BINANCE_PERP_XAU_USDT"
        and r["originalSymbol"] == "XAUUSDT"
        and positive(r["contractSize"]) == 1
        and positive(r["lotSize"]) == positive(r["minSize"]) == D("0.001")
        and positive(r["tickSize"]) == D("0.01")
        and D(str(r["minNotional"])) == 5
    ):
        return "long"
    return "disabled"


def instrument(a, tables, fees, cfg, start, stop):
    sym = a["bn"]
    require(sym == a["asset"] + "USDT", "unknown mapping")
    bg, gt, rx = tables
    r = rx[fees["binance_rx"]["symbol"]]
    g = gt[fees["gate"]["symbol"]]
    b = bg[fees["bitget"]["symbol"]] if "bitget" in fees else None
    require(
        r["originalSymbol"] == sym
        and r["state"] == "live"
        and positive(r["contractSize"]) == 1,
        "RX contract",
    )
    require(
        g["status"] == "trading"
        and g["is_pre_market"] is False
        and g["in_delisting"] is False
        and a["gate"] == g["name"]
        and positive(a["gate_size"]) == positive(g["quanto_multiplier"]),
        "Gate contract",
    )
    if b is not None:
        require(
            b["category"] == "USDT-FUTURES"
            and b["status"] == "online"
            and a["bitget"] == b["symbol"] == sym,
            "Bitget contract",
        )
    # Gate 最小量和步长是原生张数。与行情端的 base quantity 只换算一次。
    mult = positive(g["quanto_multiplier"])
    minimum = positive(g["order_size_min"])
    step = positive(
        g.get("order_size_step")
        or (minimum if g["enable_decimal"] and minimum < 1 else 1)
    )
    rules = [
        (
            b["quantityMultiplier"],
            b["minOrderQty"],
            b["maxOrderQty"],
            b["minOrderAmount"],
            b["priceMultiplier"],
            D(1),
        )
        if b
        else None,
        (step, minimum, g["order_size_max"], 0, g["order_price_round"], mult),
        (
            r["lotSize"],
            r["minSize"],
            r["maxLimitSize"],
            r["minNotional"],
            r["tickSize"],
            D(1),
        ),
    ]
    # 仅允许已经由 Fair Cross 的 Gate 报撤、查询和回报路径支持的原生别名。
    gate_base = {"NATGAS": "NG", "COPPER": "XCU"}.get(a["asset"], a["asset"])
    require(g["name"] == gate_base + "_USDT", "unsupported Gate alias")
    require(any(rules[:2]), "no execution venue")
    base = math.gcd(*(atoms(positive(rule[0]) * rule[5]) for rule in rules if rule))
    mark = positive(g["mark_price"])
    capital = cfg["limits"]["capital"]
    ticket = D(str(capital)) * D(str(cfg["limits"]["entry_fraction"]))
    # 此处只测预算和动作用量。不把旧 ERC 发行表的数量或当日波动率当作真实仓位。
    cap = max(
        1, int((ticket * ATOM / mark / base).to_integral_value(rounding=ROUND_CEILING))
    )
    contracts = []
    ticks = []
    for rule in rules:
        step, lo, hi, cost, tick, m = rule or (1, 1, 100, 0, 1, D(1))
        unit = D(base) / m
        require(unit == int(unit) and unit > 0, "invalid native unit")
        max_lots = min(
            int(positive(hi) * m * ATOM / base),
            int((2**53 - 1) // max(int(unit), base)),
            2**32 - 1,
        )
        require(max_lots > 0, "invalid order limit")
        config = cfg["synthetic_contract"].copy()
        config["im_rate"] = max(config["im_rate"], 1 / 3)
        if rule:
            config["mm_rate"] = max(
                config["mm_rate"], float(positive(g["maintenance_rate"]))
            )
        require(float(cost) >= 0, "negative minimum")
        config.update(
            enabled=rule is not None,
            native_atoms_per_lot=int(unit),
            native_step_atoms=atoms(step),
            min_lots=int(
                (positive(lo) * m * ATOM / base).to_integral_value(
                    rounding=ROUND_CEILING
                )
            ),
            max_order_lots=max_lots,
            max_inventory_lots=max(cap * 10, 1),
            min_notional=float(cost),
            buy_open=bool(rule),
            sell_open=bool(rule),
        )
        contracts.append(config)
        ticks.append(float(positive(tick)) if rule else None)
    asset = {
        "symbol": sym,
        "rx_small_ioc": rx_small_ioc(r),
        "base_atoms_per_lot": base,
        "mark_floor": float(mark),
        "unit_cap_lots": cap,
        # 预算先按真实可用本金缩放，Sizer 只在最终求量时乘一次切片比例并向下对齐。
        "base_quantity": float(ticket / mark),
        "reference_gross": capital * cfg["limits"]["leverage"],
        "valid_from_us": start,
        "valid_until_us": stop - 1,
        "initial_positions": [0, 0, 0],
        "contracts": contracts,
        "max_gross_fraction": cfg["symbol_gross_fraction"],
    }
    return asset, ticks


def universe(day, symbols, fees, specs, cfg):
    origin = (
        int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.UTC).timestamp())
        * 1_000_000
    )
    stop = origin + 86_400_000_000
    start = specs["observed_us"]
    fee_us = int(dt.datetime.fromisoformat(fees["as_of_utc"]).timestamp() * 1_000_000)
    require(
        origin <= start < stop
        and origin <= fee_us < stop
        and 0 < symbols["generated_ms"] <= start // 1000,
        "stale date or future symbols",
    )
    start = max(start, fee_us)
    tables = [
        unique(specs[k], field)
        for k, field in [
            ("bg_contracts", "symbol"),
            ("gt_contracts", "name"),
            ("rx_contracts", "sym"),
        ]
    ]
    assets = []
    mapping = []
    for i, a in enumerate(symbols["assets"]):
        if a["bn"] not in fees["by_symbol"]:
            continue
        asset, ticks = instrument(
            a, tables, fees["by_symbol"][a["bn"]], cfg, start, stop
        )
        assets.append(asset)
        mapping.append(
            {"id": i, "asset": a["asset"], "ticks": ticks, "peers": a.get("peers", [])}
        )
    require(len(assets) == len(fees["by_symbol"]) and assets, "incomplete market table")
    return start, stop, assets, mapping


def build(day, symbols, fees, specs, balances, cfg, *, trial=False):
    if trial:
        require(cfg is None, "trial budget cannot be overridden")
        cfg = trial_budget()
    start, stop, assets, mapping = universe(day, symbols, fees, specs, cfg)
    frames = [frame(s, cfg["limits"]["reconcile_ttl_us"]) for s in balances]
    if trial:
        for row in frames:
            for account in row["accounts"]:
                account.update(max_gross=60.0, max_leverage=1.0)
    require(
        frames
        and all(start <= r["ts_us"] < stop for r in frames)
        and all(a["ts_us"] < b["ts_us"] for a, b in itertools.pairwise(frames)),
        "missing or unordered evidence",
    )
    return {
        "kind": "flat_shadow",
        "day": day,
        "mapping": mapping,
        "frames": frames,
        "fee_as_of": fees["as_of_utc"],
        "plan": {"limits": cfg["limits"], "assets": assets},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", required=True)
    for k in ("symbols", "fees", "specs", "output"):
        parser.add_argument("--" + k, type=Path, required=True)
    parser.add_argument("--accounts", type=Path, nargs="+", required=True)
    budget = parser.add_mutually_exclusive_group()
    budget.add_argument("--budget", type=Path, default=HERE / "sizing_reference.json")
    budget.add_argument(
        "--trial-budget",
        action="store_true",
        help="复用限时试跑的 75%% 切片、全额保证金压力和分所上限，仅生成 flat_shadow",
    )
    args = parser.parse_args()

    def read(p):
        return json.loads(p.read_bytes())

    result = build(
        args.day,
        read(args.symbols),
        read(args.fees),
        read(args.specs),
        [read(p) for p in args.accounts],
        None if args.trial_budget else read(args.budget),
        trial=args.trial_budget,
    )
    with os.fdopen(
        os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w"
    ) as f:
        json.dump(result, f, allow_nan=False)
    print(
        len(result["mapping"]),
        "assets,",
        len(result["frames"]),
        "independent checks, shadow only",
    )


if __name__ == "__main__":
    main()
