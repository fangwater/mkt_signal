"""Offline fair_cross indices. One immutable input is one ledger, never joined across runs."""
from collections import defaultdict
from decimal import Decimal
import json

import attribution as audit
from attribution import require

NAMES = ("Bitget", "Gate", "Binance")
FUTURES = {name + "Futures": name for name in NAMES}
ZERO = Decimal(0)


def number(x):
    d = Decimal(str(x))
    require(d.is_finite(), "non-finite input")
    return d


def make_run(label, mode, note, **stats):
    return dict(label=label, mode=mode, note=note, stats=stats,
                rows={"orders": [], "fills": [], "pairs": [], "issues": []})


def journal(root):
    m, events, orders = audit.load(root)
    paper = m["mode"] == "paper"
    require(not paper or len(m["assets"]) == 1, "multiple paper instruments")
    reports = audit.reports(root, events) if paper else {}
    facts, ready = audit.execution_rows(root, m, events, reports) if paper else ([], False)
    pairs, residual = [], []
    if ready:
        facts.sort(key=lambda f: (f["event"], f["trade_us"]))
        pairs, residual = audit.pair_rows(facts, m, events, reports)
    total = sum((p["net"] for p in pairs), ZERO) if pairs else None
    qty = sum((q["side"] * q["qty"] * q["base_per_lot"] for q in residual), ZERO) if ready else None
    verified = sum(bool(t["from_key"]) for t in facts)
    pending = sum(t["qty"] for t in facts if t["cancel_pending"] and t["from_key"])
    if paper:
        note = "演练成交。按回报顺序 FIFO 配平，净额只含已配平价差和实记费用，未计资金费。"
        if not ready:
            note = "成交、回报或费用不完整，暂停本批次配平。"
    else:
        note = "历史行情上的虚拟决策，无成交回报。仅核对定价、门槛与订单版本。"
    run = make_run("Run " + str(m["run"]), "演练 · 合成成交" if paper else "历史行情 · 仅信号", note,
                   verified=verified, pending=pending if ready else None, net=total, residual=qty,
                   gross=sum((p["gross"] for p in pairs), ZERO) if pairs else None,
                   fees=sum((p["fees"] for p in pairs), ZERO) if pairs else None,
                   matched=len(pairs), decisions=len(events), orders=len(orders),
                   cancels=sum(r["key"]["action"] == "cancel" for r in events.values()))
    rows = run["rows"]

    def identity(k):
        return dict(venue=NAMES[k["venue"]], symbol=m["assets"][k["asset"]], order=str(k["order"]),
                    side="BUY" if k["side"] == 1 else "SELL")

    # Ex-post display only. Never use a later callback to alter the replayed decision.
    units = {}
    if paper:
        for report in audit.read_lines(root/"reports.jsonl"):
            a = report.get("account")
            if a:
                rates = (number(a["base_per_lot"]), number(a["native_per_lot"]))
                require(min(rates) > 0 and units.setdefault(report["order"], rates) == rates,
                        "inconsistent report units")
    for oid, history in orders.items():
        chain = [r["key"]["decision"] for r in history]
        for r in history:
            k = r["key"]
            ex = audit.explain(r, events)
            d = audit.drivers(r["model"])
            factors = []
            if d:
                x = r["model"]["inputs"]
                inputs = x["micro_trend"] + [x["bn_basket_imbalance"], x["bn_basket_momentum"]]
                factors = list(zip(audit.NAMES, inputs, r["model"]["coefficients"], d["terms_bp"], strict=True))
            gates = []
            if r["test"]:
                for i, (field, threshold, name) in enumerate(audit.MEASURES):
                    if r["price_checks"] & (128 << i):
                        gates.append([name, r["test"][field], r["test"][threshold]])
            rows["orders"].append(dict(**identity(k), action=audit.LABELS[k["action"]], role=audit.LABELS[k["role"]],
                decision=k["decision"], version=k["version"], version_by=r["version_by"], chain=chain,
                reason=audit.REASONS[k["primary"]], causes=[audit.REASONS[c] for c in r["causes"]],
                price=r["proposed_price"] if r["proposed_price"] is not None else r["old_price"],
                explanation=ex["explanation"], gates=gates, factors=factors, fair=ex["now_fair"],
                basis=ex["basis_bp"], spot=ex["spot_bp"], us=ex["us_bp"], mid=d and d["mid"],
                changes=audit.changes(r) if k["role"] == "entry" else {}, queue=ex["queue_estimate"],
                from_key=r["from_key"], size=(r["paper"] or {}).get("remaining"),
                lot=units.get(oid), budget=(r["paper"] or {}).get("budget")))
            if oid in units:
                info = rows["orders"][-1]
                info["amounts"] = [info["size"] * rate for rate in units[oid]]
    rows["orders"].sort(key=lambda t: t["decision"])
    owner = {}
    for f in facts:
        require(f["order"] in orders, "unknown TradeLite order")
        k = orders[f["order"]][0]["key"]
        require(k["venue"] == f["venue"], "wrong trade venue")
        require(number(f["price"]) > 0 and number(f["base_per_lot"]) > 0
                and number(f["native_per_lot"]) > 0, "invalid execution values")
        if f["fee"] is not None:
            number(f["fee"])
        t = dict(**identity(k), trade=str(f["trade_id"]), price=f["price"], fee=f["fee"],
                 role="Maker" if f["maker"] else "Taker", time_us=f["trade_us"],
                 qty=f["qty"], base=f["qty"] * number(f["base_per_lot"]),
                 native=f["qty"] * number(f["native_per_lot"]), decision=f["decision"],
                 cancel=f["cancel_pending"], status=f["reconciliation"], from_key=f["from_key"])
        rows["fills"].append(t)
        if not f["from_key"] or f["fee"] is None:
            rows["issues"].append(t)
        if f["from_key"]:
            owner[f["event"], f["order"]] = f["decision"]
    for key, report in reports.items():
        if key not in owner:
            rows["issues"].append(dict(**identity(events[report["version_by"]]["key"]),
                                       status="累计回报缺可核对的成交", qty=report["delta_qty"]))
    for p in pairs:
        a, b = (events[p[t + "_decision"]]["key"] for t in ("open", "close"))
        rows["pairs"].append(dict(**p, **identity(a), other=NAMES[b["venue"]], other_order=str(b["order"])))
    return run


def parquet_rows(path, fields):
    import pyarrow.parquet as pq
    data = pq.ParquetFile(path)
    require(set(fields) <= set(data.schema_arrow.names), "wrong export schema: " + path.name)
    seen = {}
    for batch in data.iter_batches(batch_size=8192, columns=fields, use_threads=False):
        for row in batch.to_pylist():
            key = row["key"]
            require(key is not None and str(key), "missing storage key")
            if key in seen:
                require(seen[key] == row, "conflicting storage key")
                continue
            seen[key] = row
            yield row


def export(root, label):
    """Trade is cumulative, Uniform incremental. Price in Uniform may only be an order limit."""
    require((root/"trade_updates.parquet").is_file(), "need full trade_updates.parquet, not unmatched")
    require((root/"uniform_orders.parquet").is_file(), "need uniform_orders.parquet")
    path = root/"quantity_map.json"
    mapping = json.loads(path.read_text()) if path.exists() else {}
    groups = defaultdict(lambda: dict(peak=ZERO, qty=ZERO, ids=set(), runs=set(), parts=[], problems=set()))
    common = ["key", "symbol", "trading_venue", "client_order_id", "side", "price"]
    for trade in (True, False):
        name = "trade_updates" if trade else "uniform_orders"
        fields = (["order_id", "cumulative_filled_quantity"] if trade else
                  ["update_ts", "amount_update", "fill_liquidity", "from_key_hex"])
        for r in parquet_rows(root/(name+".parquet"), common+fields):
            v, symbol, side = r["trading_venue"], r["symbol"], r["side"]
            require(v in FUTURES and side in ("BUY", "SELL") and symbol and r["client_order_id"],
                    "expected isolated fair_cross futures export with client IDs")
            q = number(r["cumulative_filled_quantity" if trade else "amount_update"])
            require(q >= 0, "negative quantity in unsigned field")
            if not q:
                continue
            units = mapping.get(v + ":" + symbol) if trade else None
            if units:
                factor = number(units["base_per_trade_unit"])
                require(factor > 0 and units["symbol"], "bad contract units")
                q *= factor
                symbol = units["symbol"]
            group = groups[FUTURES[v], symbol, str(r["client_order_id"]), side]
            problems = group["problems"]
            if trade:
                if not units:
                    problems.add("未声明 Trade 数量换算")
                if not r["order_id"]:
                    problems.add("缺交易所订单号")
                group["ids"].add(r["order_id"])
                group["peak"] = max(q, group["peak"])
                continue
            group["qty"] += q
            role = r["fill_liquidity"] or "unknown"
            require(role in ("maker", "taker", "unknown"), "unknown liquidity code")
            raw = r["from_key_hex"] or ""
            decision, reason = None, None
            if raw.startswith("46434b00"):
                k = audit.unpack(bytes.fromhex(raw))
                require(NAMES[k["venue"]] == FUTURES[v] and (k["side"] == 1) == (side == "BUY")
                        and k["run"] > 0 and k["decision"] > 0, "conflicting FCK identity")
                group["runs"].add((k["run"], k["order"], k["asset"]))
                decision, reason = k["decision"], audit.REASONS[k["primary"]]
            group["parts"].append(dict(key=str(r["key"]), time_us=r["update_ts"], role=role.title(),
                                       base=q, limit=number(r["price"]), decision=decision,
                                       reason=reason, from_key="fck:"+raw if decision else None))
    run = make_run(label, "Parquet · 离线导出",
        "按订单核对 Trade 累计峰值与 Uniform 增量和。缺逐笔费用与可靠成交价，净额留空。", verified=0)
    rows = run["rows"]
    for (venue, symbol, oid, side), g in sorted(groups.items()):
        issues = g["problems"]
        if len(g["ids"]) > 1 or len(g["runs"]) > 1:
            issues.add("订单标识冲突")
        if not g["peak"]:
            issues.add("缺 Trade")
        elif not g["qty"]:
            issues.add("缺 Uniform")
        elif not issues and abs(g["peak"] - g["qty"]) > max(g["peak"], g["qty"])*Decimal("1e-10"):
            issues.add("两侧数量不符")
        t = dict(venue=venue, symbol=symbol, order=oid, side=side,
                 trade_total=g["peak"] if g["ids"] and "未声明 Trade 数量换算" not in issues else None,
                 base=g["qty"] if g["parts"] else None, parts=g["parts"],
                 status=" / ".join(sorted(issues)) if issues else "数量相符")
        rows["fills"].append(t)
        if issues:
            rows["issues"].append(t)
        else:
            run["stats"]["verified"] += 1
    return run
