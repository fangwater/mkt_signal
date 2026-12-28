"""JP Fair Cross 的只读账户核验。只接受内置的 GET，输出不含凭证和账户标识。"""

import argparse
import http.client
import json
import os
import re
import sys
import time
import tomllib
from decimal import Decimal as D
from pathlib import Path
from urllib.parse import urlencode

HOSTS = {
    "bn": "fapi.binance.com",
    "bg": "api.bitget.com",
    "rx": "api.liquiditytech.com",
    "gate": "api.gateio.ws",
}


def get(key):
    v, path, *options = ENDPOINTS[key]
    params = options[0] if options else {}
    public = len(options) > 1 and options[1]
    params = params or {}
    q = urlencode(sorted(params.items()))
    url = path + ("?" + q if q else "")
    e = os.environ
    if public:
        headers = {}
    elif v == "gate":
        ts = str(int(time.time()))
        headers = {
            "KEY": e["GATE_API_KEY"],
            "Timestamp": ts,
            "SIGN": gate_sign("GET", path, q, "", e["GATE_API_SECRET"], ts),
        }
    elif v == "bg":
        ts = str(time.time_ns() // 1_000_000)
        headers = {
            "ACCESS-KEY": e["BITGET_API_KEY"],
            "ACCESS-PASSPHRASE": e["BITGET_API_PASSPHRASE"],
            "ACCESS-TIMESTAMP": ts,
            "ACCESS-SIGN": bitget_sign(e["BITGET_API_SECRET"], ts, "GET", url, ""),
        }
    else:
        headers = signed_headers(e["LTP_API_KEY"], e["LTP_API_SECRET"], params)
    if v == "gate":
        headers["X-Gate-Size-Decimal"] = "1"
    ip = (
        tomllib.loads(Path("trade_engine.toml").read_text())["local_ips"][0]
        if v == "rx"
        else None
    )
    conn = http.client.HTTPSConnection(
        HOSTS[v], timeout=6, source_address=(ip, 0) if ip else None
    )
    try:
        conn.request(
            "GET",
            url,
            headers={
                **headers,
                "Accept": "application/json",
                "Content-Type": "application/json",
            },
        )
        response = conn.getresponse()
        data = json.loads(response.read(), parse_float=D)
        if (
            response.status != 200
            or (v == "bg" and data.get("code") != "00000")
            or (v == "rx" and data.get("code") != 200000)
        ):
            raise RuntimeError(f"{v} {path} HTTP {response.status}")
        return data if v in ("gate", "bn") else data["data"]
    finally:
        conn.close()


category = {"category": "USDT-FUTURES"}
ENDPOINTS = {
    "bg_mode": ("bg", "/api/v3/account/settings"),
    "bg_account": ("bg", "/api/v3/account/assets"),
    "bg_pos": ("bg", "/api/v3/position/current-position", category),
    "bg_orders": ("bg", "/api/v3/trade/unfilled-orders", {**category, "limit": "100"}),
    "bg_algo": ("bg", "/api/v3/trade/unfilled-strategy-orders", category),
    "gt_mode": ("gate", "/api/v4/futures/usdt/accounts"),
    "gt_account": ("gate", "/api/v4/unified/accounts", {"currency": "USDT"}),
    "gt_pos": ("gate", "/api/v4/futures/usdt/positions", {"holding": "true"}),
    "gt_orders": ("gate", "/api/v4/futures/usdt/orders", {"status": "open"}),
    "gt_algo": ("gate", "/api/v4/futures/usdt/price_orders", {"status": "open"}),
    "rx_account": ("rx", "/api/v1/trading/account"),
    "rx_pos": ("rx", "/api/v1/trading/position", {"exchange": "BINANCE"}),
    "rx_orders": (
        "rx",
        "/api/v1/trading/orders",
        {"exchange": "BINANCE", "page": "1", "pageSize": "1000"},
    ),
    "rx_algo": (
        "rx",
        "/api/v1/algo/openOrders",
        {"exchange": "BINANCE", "page": "1", "pageSize": "1000"},
    ),
    "bg_funding": (
        "bg",
        "/api/v2/mix/market/current-fund-rate",
        {"productType": "USDT-FUTURES"},
        True,
    ),
    "bn_funding": ("bn", "/fapi/v1/premiumIndex", {}, True),
    "gt_contracts": ("gate", "/api/v4/futures/usdt/contracts", {}, True),
    "bg_contracts": ("bg", "/api/v3/market/instruments", category, True),
    "rx_contracts": ("rx", "/api/v1/trading/sym/info"),
}


def check(ok, msg):
    if not ok:
        raise ValueError(msg)


def amount(row, field):
    value = D(str(row[field]))
    check(value.is_finite(), "invalid " + field)
    return value


def verify(rows, now_us, start_us, portfolio):
    return {
        "kind": "flat_shadow",
        **verified_balances(rows, now_us, start_us, portfolio),
    }


def rx_active(rows, portfolio):
    """RX position 接口可能保留零仓占位，实际交易所还要由合约名与账户共同核对。"""
    check(isinstance(rows, list), "invalid RX position list")
    seen = set()
    active = []
    for r in rows:
        sym = r["sym"]
        check(
            str(r["portfolioId"]) == portfolio
            and r.get("exchangeType", "BINANCE") == "BINANCE"
            and re.fullmatch(r"BINANCE_PERP_[A-Z0-9]+_USDT", sym)
            and sym not in seen
            and r["positionSide"] in ("NONE", "NET")
            and not r.get("tpslOrder"),
            "RX position scope",
        )
        seen.add(sym)
        if amount(r, "positionQty") != 0:
            active.append(r)
        else:
            check(
                all(
                    amount(r, key) == 0
                    for key in (
                        "positionMM",
                        "positionMargin",
                        "positionValue",
                        "unrealizedPNL",
                    )
                ),
                "RX zero row has economic exposure",
            )
    return active


def inventory(rows, plan, portfolio):
    """将单向合约数量转换成标的 1e-8 单位。独立 GET 不产生可交易数量。"""
    local = rows["bg_pos"]
    bg = local["list"] or []
    gt, rx = rows["gt_pos"], rx_active(rows["rx_pos"], portfolio)
    check(
        not local.get("cursor") and isinstance(gt, list) and isinstance(rx, list),
        "partial positions",
    )
    if not bg and not gt and not rx:
        return None
    check(plan and len(bg) + len(gt) == len(rx) == 1, "unpaired or unowned positions")
    v = 0 if bg else 1
    r = rx[0]
    sym = r["sym"]
    found = [
        (i, a)
        for i, a in enumerate(plan["plan"]["assets"])
        if sym == "BINANCE_PERP_" + a["symbol"][:-4] + "_USDT"
    ]
    check(len(found) == 1, "unknown symbol")
    i, asset = found[0]
    name = asset["symbol"]
    if bg:
        b = bg[0]
        check(
            b["symbol"] == name and b["category"] == "USDT-FUTURES",
            "wrong Bitget instrument",
        )
        side = (b.get("posSide") or b.get("holdSide") or b.get("side") or "").lower()
        check(side in ("long", "short", "buy", "sell"), "unknown Bitget direction")
        qty = amount(b, "qty" if "qty" in b else "total")
        check(qty > 0, "unexpected Bitget size")
        qty *= -1 if side in ("short", "sell") else 1
    else:
        base = name[:-4]
        native = {"NATGAS": "NG", "COPPER": "XCU"}.get(base, base) + "_USDT"
        check(
            gt[0]["contract"] == native and gt[0]["mode"] == "single",
            "wrong Gate position",
        )
        qty = amount(gt[0], "size")
    check(
        amount(r, "positionMM") > 0
        and amount(r, "positionMargin") > 0
        and abs(amount(r, "positionValue")) > 0,
        "RX live position lacks margin evidence",
    )
    native = [D(0), D(0), amount(r, "positionQty")]
    native[v] = qty
    atoms = []
    for c, n in zip(asset["contracts"], native, strict=True):
        units = n * 10**8
        check(
            n == 0 or (c["enabled"] and units % c["native_step_atoms"] == 0),
            "untradeable grid",
        )
        a = units * asset["base_atoms_per_lot"] / c["native_atoms_per_lot"]
        check(int(a) == a and abs(a) < 2**63, "bad position precision")
        atoms.append(int(a))
    check(sum(atoms) == 0 and atoms[2] != 0, "unequal hedge")
    return {"asset": i, "base_atoms": atoms}


def verified_balances(rows, now_us, start_us, portfolio, plan=None):
    """初始及最终核账仅接受空仓。运行中的配对核账须由调用者提供当次计划。"""
    check(0 <= now_us - start_us <= 15_000_000, "snapshot too slow")
    proof = inventory(rows, plan, portfolio) if plan else None
    m, b = rows["bg_mode"], rows["bg_account"]
    check(
        m["accountMode"] == "unified" and m["holdMode"] == "one_way_mode",
        "wrong Bitget mode",
    )
    for key in ("bg_orders",) if proof else ("bg_pos", "bg_orders"):
        # UTA 空仓返回 list:null，未结委托返回 list:[]。
        r = rows[key]
        check(
            (r["list"] == [] or (key == "bg_pos" and r["list"] is None))
            and not r.get("cursor"),
            key,
        )
    check(rows["bg_algo"] == [], "Bitget strategy orders")
    check(
        (
            all(amount(b, k) > 0 for k in ("imr", "mmr"))
            and abs(amount(b, "positionValue")) > 0
        )
        if proof and proof["base_atoms"][0]
        else all(amount(b, k) == 0 for k in ("imr", "mmr", "positionValue")),
        "Bitget exposure",
    )
    check(
        bool(b["assets"])
        and all(
            amount(a, "debt") == 0
            and amount(a, "locked") == 0
            and amount(a, "loan") == 0
            for a in b["assets"]
        ),
        "Bitget debt or locked",
    )
    m, g = rows["gt_mode"], rows["gt_account"]
    check(
        m["position_mode"] == "single"
        and m["in_dual_mode"] is False
        and g["mode"] in ("multi_currency", "portfolio")
        and g["locked"] is False,
        "Gate mode or lock",
    )
    check(0 <= now_us // 1000 - int(g["refresh_time"]) <= 15_000, "old Gate snapshot")
    check(
        all(
            rows[k] == []
            for k in (
                ("gt_orders", "gt_algo")
                if proof
                else ("gt_pos", "gt_orders", "gt_algo")
            )
        ),
        "Gate outstanding",
    )
    if (
        not proof
        and amount(g, "unified_account_total_liab") == 0
        and amount(g, "total_maintenance_margin") == 0
        and amount(g, "total_initial_margin") > 0
        and amount(m, "position_margin") == 0
        and amount(m, "order_margin") == 0
    ):
        raise ValueError("Gate initial margin pending")
    check(
        amount(g, "unified_account_total_liab") == 0
        and all(
            (
                amount(g, k) > 0
                if proof and proof["base_atoms"][1]
                else amount(g, k) == 0
            )
            for k in ("total_initial_margin", "total_maintenance_margin")
        ),
        "Gate exposure",
    )
    candidates = [a for a in rows["rx_account"] if a["exchangeType"] == "BINANCE"]
    check(
        len(candidates) == 1 and str(candidates[0]["portfolioId"]) == portfolio,
        "RX scope",
    )
    x = candidates[0]
    check(
        x["accountStatus"] == "NORMAL" and x["positionMode"] == "NET",
        "RX status or mode",
    )
    check(
        amount(x, "debtMargin") == 0
        and (
            # RX 的总占用包含合约持仓保证金。仅认可同一快照中由合约完全解释的占用。
            amount(x, "frozenMargin") == amount(x, "perpMargin") > 0
            and abs(amount(x, "positionValue")) > 0
            and amount(x, "maintainMargin") > 0
            and amount(x, "uniMMR") > 2
            if proof
            else not rx_active(rows["rx_pos"], portfolio)
            and all(
                amount(x, k) == 0
                for k in (
                    "positionValue",
                    "maintainMargin",
                    "perpMargin",
                    "frozenMargin",
                )
            )
        ),
        "RX exposure",
    )
    for k in ("rx_orders", "rx_algo"):
        r = rows[k]
        check(r["totalSize"] == 0 and r["list"] == [] and r["page"] == 1, k)
    levels = [
        (
            amount(b, "accountEquity"),
            amount(b, "effEquity"),
            amount(b, "effEquity") - amount(b, "imr"),
        ),
        (
            amount(g, "unified_account_total_equity"),
            amount(g, "total_margin_balance"),
            amount(g, "total_available_margin"),
        ),
        (amount(x, "equity"), amount(x, "validMargin"), amount(x, "availableMargin")),
    ]
    check(all(min(values) > 0 for values in levels), "no margin")
    if proof:
        mm = [
            amount(b, "mmr"),
            amount(g, "total_maintenance_margin"),
            amount(x, "maintainMargin"),
        ]
        check(
            all(m >= 0 and levels[i][1] > 2 * m for i, m in enumerate(mm)),
            "insufficient margin cover",
        )
        proof.update(
            maintenance=list(map(float, mm)), uni_mmr=float(amount(x, "uniMMR"))
        )
    # 只有策略持仓、成交序号和时间水位也一致时才允许核销成交预扣。
    return {
        **({"pair": proof} if proof else {}),
        "observed_us": now_us,
        "started_us": start_us,
        "gate_refresh_us": int(g["refresh_time"]) * 1000,
        "accounts": [
            {
                "venue": v,
                "equity": float(e),
                "collateral": float(c),
                "available": float(a),
            }
            for v, (e, c, a) in zip(
                ("bitget", "gate", "binance_rx"), levels, strict=True
            )
        ],
    }


def specs(read):
    fields = {
        "bg_funding": "symbol fundingRate nextUpdate",
        "bn_funding": "symbol lastFundingRate nextFundingTime",
        "gt_contracts": "funding_rate funding_next_apply name status in_delisting enable_decimal is_pre_market order_size_min order_size_step order_size_max quanto_multiplier order_price_round mark_price maintenance_rate",
        "bg_contracts": "symbol status category minOrderQty minOrderAmount maxOrderQty priceMultiplier quantityMultiplier",
        "rx_contracts": "sym state originalSymbol lotSize tickSize contractSize minNotional minSize maxLimitSize",
    }
    result = {}
    for key, names in fields.items():
        raw = read(key)
        if key == "rx_contracts":
            raw = [
                r
                for name, r in raw.items()
                if name.startswith("BINANCE_PERP_") and name == r["sym"]
            ]
        result[key] = [{n: r.get(n) for n in names.split()} for r in raw]
    return dict(observed_us=time.time_ns() // 1000, **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--read-account", action="store_true")
    parser.add_argument("--inventory-plan", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--specs", action="store_true")
    mode.add_argument("--attest-run", type=int)
    args = parser.parse_args()
    if not args.read_account:
        print("dry-run, no network requests")
        return
    global bitget_sign, gate_sign, signed_headers
    if "bitget_sign" not in globals():
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
        from flatten_bitget_pm import bitget_sign
        from flatten_gate_pm import gate_sign
        from neutralize_rapidx_binance import signed_headers
    if args.specs:
        result = specs(get)
    else:
        plan = None
        if args.inventory_plan:
            plan = json.loads(args.inventory_plan.read_bytes())
            check(
                args.attest_run
                and plan["run"] == args.attest_run
                and plan["kind"] == "bounded_trial",
                "unbound plan",
            )
        start = time.time_ns() // 1000
        rows = {
            k: get(k) for k in ENDPOINTS if not k.endswith(("_contracts", "_funding"))
        }
        balances = verified_balances(
            rows, time.time_ns() // 1000, start, os.environ["LTP_PORTFOLIO_ID"], plan
        )
        if args.attest_run is None:
            result = dict(kind="flat_shadow", **balances)
        else:
            check(args.attest_run > 0, "invalid trial identifier")
            result = dict(
                kind="verified_pair" if balances.get("pair") else "verified_flat",
                run=args.attest_run,
                **balances,
            )
    print(json.dumps(result, allow_nan=False, default=str))


if __name__ == "__main__":
    main()
