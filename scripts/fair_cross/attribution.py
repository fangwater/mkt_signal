#!/usr/bin/env python3
"""Validate fair_cross decision journals, explain each action and match optional paper executions."""
import argparse
import csv
import json
import math
import struct
from collections import Counter, defaultdict, deque
from decimal import Decimal
from html import escape
from pathlib import Path

KEY = struct.Struct("<4sBBbBQQQQqIHBBII")
ACTIONS = ["", "place", "amend", "cancel", "invalidate", "retain"]
ROLES = ["", "entry", "hedge", "protect"]
VENUES = ["bitget", "gate", "binance"]
REASONS = dict(
    risk_stop="已要求停止开仓", feed_gap="行情中断或重置", price_unavailable="缺少有效定价",
    self_cross="存在自成交风险", exposure_covered="已无同方向对冲需求", partial_fill="部分成交后撤余量",
    other_filled_off_touch="另一首腿已成交，本单偏离一档", fair_reversed="FairPrice 未越过对侧一档",
    local_edge="本所费后优势不足", hedge_edge="Binance 对冲余量不足", touch_changed="一档变化且原信号仍通过",
    entry_edge="FairPrice 穿过对侧，且本所和对冲余量均达标", passive_hedge="有未覆盖敞口，在 Binance RX 本侧一档挂单配对",
    protective_ioc="按触发原因在 RX 主动配对，或对已确认仓位紧急减仓",
    peer_cancel="Binance 截面逆向且可挡成交损失达到门槛", maker_value="预计成交比例、逆向损耗与对冲成本计入后挂单价值非正",
    taker_first="双腿扣费并扣除常态升贴水后，卫星所主动捕获价差",
    early_maker="队前量接近耗尽，成交与增量价值达标，提前预挂 RX",
    parent_changed="父单失效、实际净仓变化或提前对冲窗口结束", joint_fill="同向双成压力耗尽剩余边际",
    price_through="同侧一档严格穿过已生效首腿限价，复核未确认敞口")
NAMES = ("imbalance cube micro_bps imb_pulse ofi8 ofi32 mid8 mid32 net_trades micro_move "
         "fast_pulse spread_imb bn_basket_imbalance bn_basket_momentum").split()
LABELS = dict(place="报单", amend="改单", cancel="撤单", invalidate="数据失效", retain="保留原价",
              entry="首腿", hedge="被动对冲", protect="IOC 保护")
CHECKS = dict(entry=896, hedge=256, protect=0)
MEASURES = [("fair_clear_bp", "min_clear_bp", "穿价"), ("local_bp", "buffer_bp", "本所"),
            ("hedge_bp", "buffer_bp", "对冲")]


def require(ok, message):
    if not ok:
        raise ValueError(message)


def verify_prior_gate(rows, final):
    """Gate 的历史回放独立计数，禁止用隔离标记隐藏本轮成交。"""
    require(len(rows) == final["counts"].get("prior_gate_reports", 0),
            "prior Gate count drift")
    for r in rows:
        require(r["venue"] == 1 and r["cumulative"] == 0
                and 0 < r["venue_event_us"] < final["start"] - 60_000_000,
                "invalid prior Gate evidence")


def read_lines(path):
    with path.open(encoding="utf-8") as f:
        for line in f:
            yield json.loads(line)


def near(a, b):
    return math.isclose(a, b, rel_tol=2e-12, abs_tol=2e-10)


def unpack(raw):
    require(len(raw) == KEY.size, "incomplete binary key")
    (magic, action, venue, side, role, run, decision, order, opened_by, time_us, version, asset,
     primary, source, reasons, revision) = KEY.unpack(raw)
    require(magic == b"FCK\0" and 0 < action < len(ACTIONS) and 0 < role < 4 and side in (-1, 1)
            and venue < 3 and 0 < reasons < 1 << len(REASONS) and time_us >= 0
            and primary == (reasons & -reasons).bit_length()-1, "invalid key")
    return dict(action=ACTIONS[action], venue=venue, side=side, role=ROLES[role], run=run,
                decision=decision, order=order, opened_by=opened_by, time_us=time_us, version=version,
                asset=asset, primary=list(REASONS)[primary], source=source, reasons=reasons, revision=revision)


SOURCES = ("binance", "bitget", "gate", "spot", "bybit")


def shared_drivers(p):
    """按成交当时的五路价格重建共同价。原始 Binance RX 对冲预测单列。"""
    shared = p.get("shared")
    if not shared:
        return {}
    fields = ("weights", "normalized_bp", "trend_bp", "error_bp", "prior_ratio", "age_us", "width_bp")
    for field in fields:
        v = shared[field]
        require(len(v) == len(SOURCES) and all(math.isfinite(x) for x in v), "invalid shared inputs")
    w = shared["weights"]
    require(min(w) >= 0 and w[0] > 0 and near(sum(w), 1.), "invalid shared weights")
    mid = (p["bn"]["bid"] + p["bn"]["ask"]) / 2
    x = sum(a*b for a, b in zip(w, shared["normalized_bp"], strict=True))
    z = sum(a*b for a, b in zip(w, shared["trend_bp"], strict=True))
    prediction = p.get("fair_price_100ms") or p.get("prediction")
    require(near(mid*math.exp(x*1e-4), shared["center"])
            and near(mid*math.exp((x+z)*1e-4), shared["fair"])
            and near(1e4*math.expm1((x+z)*1e-4)-prediction["online_bp"], shared["adjustment_bp"]),
            "shared price cannot be reconciled")
    out = {"shared_" + k: shared[k] for k in ("center", "fair", "adjustment_bp")}
    for i, name in enumerate(SOURCES):
        for field in fields:
            out[name + "_" + ("weight" if field == "weights" else field)] = shared[field][i]
    return out


def paper_model(row, key):
    p, source = row["price"], row["origin"]
    leg = p[VENUES[key["venue"]]] if key["venue"] != 2 else {}
    side = key["side"]
    ref = leg.get("decision_fair")
    return dict(bn=p["bn"], inputs=p["inputs"], prediction=p["fair_price_100ms"],
                shared=p.get("shared") if key["venue"] < 2 else None,
                coefficients=source["coefficients"], terms_bp=source["terms_bp"], basis_bp=leg.get("basis_bp", 0),
                base_fair=leg.get("fair_price", p["fair_price_100ms"]["fair"]),
                local=leg.get("quote", p["bn"]), status=leg.get("status", p["status"]),
                decision_fair=ref[int(side < 0)] if ref else None, spot=p.get("spot"), us=p.get("us"),
                us_model=leg.get("us_buy" if side == 1 else "us_sell"),
                pricing_run=source["run"], pricing_seq=row["seq"], pricing_us=p["decision_us"])


def drivers(model):
    if not model or not model["terms_bp"] or model["basis_bp"] is None:
        return None
    bn = model["bn"]
    ref = model["decision_fair"] or {}
    return dict(mid=(bn["bid"]+bn["ask"])/2, terms_bp=model["terms_bp"], basis_bp=model["basis_bp"],
                spot_bp=ref.get("spot_bp", 0), us_bp=ref.get("us_bp", 0),
                shared_bp=(model.get("shared") or {}).get("adjustment_bp", 0.))


def validate_test(row):
    t, model, key = row["test"], row["model"], row["key"]
    if not t:
        require(key["action"] == "invalidate" or key["role"] == "protect", "missing test")
        return
    s, fair, px, hedge, fee = key["side"], t["fair"], t["touch"], t["hedge_touch"], t["maker_bp"]
    metrics = (s*1e4*(fair-t["opposite"])/fair, s*1e4*(fair-px)/fair-fee,
               s*1e4*(hedge-px)/px-(fee+t.get("hedge_maker_bp",fee)*hedge/px))
    failed = 0
    for i, ((name, threshold, _), value) in enumerate(zip(MEASURES, metrics)):
        require(near(t[name], value), f"inconsistent {name}")
        if t[name] <= t[threshold]:
            failed |= 128 << i
    require(failed == t["failed"], "failed mask mismatch")
    if key["action"] != "invalidate":
        require(key["reasons"] & 896 == failed & row["price_checks"], "wrong price gate")
    if key["action"] in ("place", "amend"):
        require(near(row["proposed_price"], px), "order off touch")
    if model:
        d = drivers(model)
        require(d and len(d["terms_bp"]) == 14, "missing factor evidence")
        x = model["inputs"]
        raw = x["micro_trend"]+[x["bn_basket_imbalance"], x["bn_basket_momentum"]]
        # serde 输出 float32 的最短十进制，乘法前还原发布精度。
        for value, weight, term in zip(raw, model["coefficients"], d["terms_bp"], strict=True):
            value32 = struct.unpack("<f", struct.pack("<f", value))[0]
            require(near(value32 * weight, term), "factor contribution mismatch")
        bp = min(10, max(-10, sum(d["terms_bp"])))
        shared_drivers(model)
        base = d["mid"]*(1+(bp+d["basis_bp"]+d["shared_bp"])*1e-4)
        ref = model["decision_fair"]
        if ref:
            w = ref["weights"] or [0, 0]
            spot = model["spot"]["residual_bp"] if ref["sources"] & 1 else 0
            us = s*model["us_model"]["us_adjustment_bp"] if ref["sources"] & 2 else 0
            a, b = w[0]*spot, w[1]*max(-25., min(25., us))
            scale = 10/max(10, abs(a+b))
            require(near(a*scale, d["spot_bp"]) and near(b*scale, d["us_bp"]) and near(fair, ref["fair"]),
                    "overlay mismatch")
        require(near(bp, model["prediction"]["online_bp"]) and near(base, model["base_fair"])
                and near(fair, base+d["mid"]*(d["spot_bp"]+d["us_bp"])*1e-4), "fair attribution mismatch")
        side, other = ("bid", "ask") if s == 1 else ("ask", "bid")
        require(near(px, model["local"][side]) and near(t["opposite"], model["local"][other])
                and near(hedge, model["bn"][other]), "book mismatch")


def load(root):
    manifest = json.loads((root/"manifest.json").read_text())
    complete = json.loads((root/"complete").read_text())
    count = complete["decisions"]
    paper = manifest["mode"] == "paper"
    files = ["manifest.json", "from_key.bin", "decisions.jsonl"]
    if paper:
        files.extend(("reports.jsonl", "origins.jsonl"))
        extra = ("executions.jsonl", "uniform.bin")
        if any((root/name).exists() or name in complete["bytes"] for name in extra):
            files.extend(extra)
    require(complete["bytes"] == {name: (root/name).stat().st_size for name in files}, "incomplete journal")
    require(manifest["mode"] in ("paper", "price_probe") and manifest["format"] == "FCK"
            and manifest["key_bytes"] == KEY.size and manifest["run"] > 0 and manifest["revision"] > 0
            and manifest["venues"] == VENUES and manifest["reasons"] in (list(REASONS),list(REASONS)[:20],list(REASONS)[:14])
            and manifest["columns"] == NAMES[:12]+["peer_imbalance", "peer_move"], "manifest mismatch")
    origins = {}
    if paper:
        for rec in read_lines(root/"origins.jsonl"):
            event, p = rec["event"], rec["row"]
            src = p["origin"]
            require(event not in origins and src["revision"] == manifest["revision"]
                    and bytes(src["symbol"]).rstrip(b"\0").decode() == manifest["assets"][0], "origin mismatch")
            origins[event] = p
    events, orders, active = {}, defaultdict(list), {}
    with (root/"from_key.bin").open("rb") as binary:
        for seq, row in enumerate(read_lines(root/"decisions.jsonl"), 1):
            raw = binary.read(KEY.size)
            k = unpack(raw)
            oid, action = k["order"], k["action"]
            require(row["from_key"] == "fck:"+raw.hex() and k == row["key"]
                    and k["revision"] == manifest["revision"] and k["run"] == manifest["run"]
                    and k["source"] == 1+int(paper) and k["decision"] == seq
                    and k["asset"] < len(manifest["assets"]) and oid > 0 and k["version"] > 0
                    and row["price_checks"] == CHECKS[k["role"]]
                    and row["causes"] == [r for i, r in enumerate(REASONS) if k["reasons"] & (1 << i)],
                    f"key or evidence mismatch at decision {seq}")
            if action == "place":
                require(not orders[oid] and k["opened_by"] == row["version_by"] == seq and k["version"] == 1,
                        "invalid opening")
                active[oid] = (1, seq)
            else:
                old = events[k["opened_by"]]["key"]
                v = events[row["version_by"]]["key"]
                require(old["action"] == "place" and all(k[i] == old[i] for i in ("asset", "venue", "side", "role", "order"))
                        and v["order"] == oid and v["action"] in ("place", "amend")
                        and k["version"] == v["version"]+int(v["action"] == "amend"), "broken order lineage")
                if not paper:
                    require(active.get(oid) == (k["version"], row["version_by"]), "stale version")
                    if action == "amend":
                        active[oid] = (k["version"]+1, seq)
                    elif action != "retain":
                        del active[oid]
            if paper:
                require(row["paper"]["priced"] == (row["quote_seq"] in origins), "missing pricing row")
                if row["paper"]["priced"]:
                    model = row["model"] = paper_model(origins[row["quote_seq"]], k)
                    if row["previous_pass_seq"] in origins:
                        model["previous_drivers"] = drivers(paper_model(origins[row["previous_pass_seq"]], k))
            validate_test(row)
            if action == "retain":
                t = row["test"]
                require(manifest["retain_original"] and k["role"] == "entry" and k["reasons"] == 512
                        and k["side"]*(t["touch"]-row["old_price"]) > 0
                        and row["old_price"] == events[row["version_by"]]["proposed_price"] and row["proposed_price"] is None
                        and min(at_rest(row).values()) > t["buffer_bp"], "invalid retain decision")
            events[seq] = row
            orders[oid].append(row)
        require(not binary.read(1) and len(events) == count, "unexpected journal length")
    return manifest, events, orders


def reports(root, events):
    """Reconcile cumulative quantities before accepting any execution prices."""
    cumulative, terminal, expected = Counter(), set(), {}
    exchange_ids, versions = {}, {}
    for r in read_lines(root/"reports.jsonl"):
        oid, delta, event = r["order"], r["delta_qty"], r["event"]
        source = events[r["version_by"]]
        sk = source["key"]
        require(oid not in terminal and delta >= 0 and cumulative[oid]+delta == r["cum_qty"]
                and sk["order"] == oid and sk["action"] in ("place", "amend")
                and sk["version"]+int(sk["action"] == "amend") == r["version"]
                and source["paper"]["event"] < event, "inconsistent report")
        if r.get("exchange_id"):
            require(exchange_ids.setdefault(oid, r["exchange_id"]) == r["exchange_id"], "exchange id changed")
        prev = versions.get(oid, (1, sk["opened_by"]))
        require(prev[0] == r["version_before"] and
                ((r["version"], r["version_by"]) == prev or
                 (r["version"] == prev[0]+1 and sk["action"] == "amend" and source["version_by"] == prev[1]
                  and r["state"] in ("live", "reconciled"))), "report version jump")
        versions[oid] = (r["version"], r["version_by"])
        if "effective_price" in r:
            require(r["effective_price"] == source["proposed_price"], "wrong confirmed price")
        if "from_key" in r:
            require(r["from_key"] == (None if r["ambiguous_version"] else source["from_key"]),
                    "report price decision key mismatch")
        cumulative[oid] += delta
        require(cumulative[oid] <= events[sk["opened_by"]]["paper"]["remaining"], "overfill")
        if r["terminal"]:
            terminal.add(oid)
        if r["cancel_pending"]:
            c = events[r["cancel_pending"]]
            require(c["key"]["order"] == oid and c["key"]["action"] == "cancel"
                    and c["paper"]["event"] < event, "invalid cancel link")
        if delta:
            key = (event, oid)
            if key in expected:
                prev = expected[key]
                require((prev["version_by"], prev["cancel_pending"]) == (r["version_by"], r["cancel_pending"]),
                        "mixed versions in one report batch")
                r["delta_qty"] += prev["delta_qty"]
                r["ambiguous_version"] |= prev["ambiguous_version"]
            expected[key] = r
    return expected


def pair_fills(path, manifest, events, expected):
    """One instrument per paper cycle. FIFO by report event and supplied intra-event execution order."""
    with path.open(encoding="utf-8-sig", newline="") as f:
        return pair_rows(csv.DictReader(f), manifest, events, expected)


def pair_rows(rows, manifest, events, expected):
    require(manifest["mode"] == "paper", "price probes have no execution reports")
    seen, matched, actual, queue = {}, [], Counter(), deque()
    last_event = 0
    for line in rows:
        oid, event = int(line["order"]), int(line["event"])
        r = expected.get((event, oid))
        require(r and not r["ambiguous_version"] and int(line["run"]) == manifest["run"]
                and int(line["version"]) == r["version"], "unmatched or ambiguous fill")
        decision = r["version_by"]
        k = events[decision]["key"]
        trade = (k["venue"], k["asset"], line["trade_id"])
        if trade in seen:
            require(seen[trade] == line, "conflicting duplicate execution")
            continue
        seen[trade] = line
        qty, px, fee = (Decimal(str(line[field])) for field in ("qty", "price", "fee"))
        multiplier = Decimal(str((r.get("account") or {}).get("base_per_lot", 1)))
        require(multiplier.is_finite() and multiplier > 0, "invalid lot multiplier")
        require(trade[2] and event >= last_event and all(v.is_finite() for v in (qty, px, fee))
                and px > 0 and qty > 0, "bad execution values or time order")
        require((px-Decimal(str(events[decision]["proposed_price"])))*k["side"] <= 0,
                "execution beyond the confirmed limit")
        last_event = event
        actual[event, oid] += qty
        lot = dict(order=oid, decision=decision, trade=trade[2], side=k["side"], price=px,
                   qty=qty, fee=fee, cancel=r["cancel_pending"], base_per_lot=multiplier)
        while lot["qty"] and queue and queue[0]["side"] != k["side"]:
            a = queue[0]
            q = min(a["qty"], lot["qty"])
            fees = Decimal(0)
            require(a["base_per_lot"] == multiplier, "inconsistent lot size across legs")
            pair = dict(qty=q, base_qty=q*multiplier, gross=q*multiplier*a["side"]*(px-a["price"]))
            for prefix, part in (("open", a), ("close", lot)):
                for field in ("order", "decision", "trade", "price", "cancel"):
                    pair[f"{prefix}_{field}"] = part[field]
                cost = part["fee"] if q == part["qty"] else part["fee"]*q/part["qty"]
                pair[prefix+"_fee"] = cost
                fees += cost
                part["fee"] -= cost
                part["qty"] -= q
            matched.append(dict(**pair, fees=fees, net=pair["gross"]-fees))
            if not a["qty"]:
                queue.popleft()
        if lot["qty"]:
            queue.append(lot)
    require(actual == {key: r["delta_qty"] for key, r in expected.items()}, "fills do not reconcile to reports")
    return matched, list(queue)


def verify_uniform(data, t, key, manifest, events, report):
    """Exact paper_account::write_fill layout. No extension or signal BBO in these journals."""
    row = events[report["version_by"]]
    k = row["key"]
    init = events[k["opened_by"]]["paper"]["remaining"]
    symbol = manifest["assets"][k["asset"]].encode()
    # Match persist_common::native_codec::write_stored_uniform_order. FillLiquidity follows
    # the empty spread and the optional 83-byte SignalBbo, not the decision key.
    fields = struct.Struct("<7qBBB4dBI")
    start = 10 + len(symbol)
    pos = start + fields.size
    require(len(data) == pos + KEY.size + 2 + 83 + 1
            and data[:start] == struct.pack("<qH", t["recv_us"], len(symbol)) + symbol
            and data[pos:pos+KEY.size] == bytes.fromhex(key[4:])
            and data[pos+KEY.size:-1] == bytes(85), "uniform frame or from_key mismatch")
    create, update, signal, submit, local, market, oid, venue, kind, side, price, offset, amount, delta, status, size = (
        fields.unpack_from(data, start))
    require((create, update, signal, submit, local, market, oid) ==
            (0, t["trade_us"], k["time_us"], 0, t["recv_us"], 0, t["order"])
            and (venue, kind, side) == ((7, 9, 1)[k["venue"]], 1, 1 if k["side"] == 1 else 2)
            and size == KEY.size and price == t["price"] and offset == 0
            and status == report["account"]["status"] and type(t["maker"]) is bool
            and data[-1] == (1 if t["maker"] else 2)
            and amount == init * t["base_per_lot"] and delta == t["qty"] * t["base_per_lot"],
            "uniform execution mismatch")


def execution_rows(root, manifest, events, expected):
    """Cross-check the binary fill key with the order update that actually moved inventory."""
    rows, counts, seen = [], Counter(), set()
    if not (root/"executions.jsonl").is_file():
        return [], False
    with (root/"uniform.bin").open("rb") as binary:
        for rec in read_lines(root/"executions.jsonl"):
            t, event, key = rec["execution"], rec["event"], rec["from_key"]
            order = t["order"]
            trade = t["venue"], t["trade_id"]
            require(trade not in seen and t["qty"] > 0 and t["price"] > 0, "invalid TradeLite fact")
            seen.add(trade)
            r = expected.get((event, order))
            reason = "未匹配累计回报"
            if r:
                require(r.get("account") and t["base_per_lot"] == r["account"]["base_per_lot"]
                        and t["native_per_lot"] == r["account"]["native_per_lot"]
                        and events[r["version_by"]]["key"]["venue"] == t["venue"], "wrong execution identity")
                reason = "改单版本未确认" if r["ambiguous_version"] else "成交明细数量不齐"
            if key:
                require(r and key == r["from_key"] and not r["ambiguous_version"], "wrong fill price owner")
                header = binary.read(4)
                size = int.from_bytes(header, "little")
                require(len(header) == 4 and KEY.size < size <= 512, "invalid uniform record size")
                data = binary.read(size)
                require(len(data) == size, "truncated uniform frame")
                verify_uniform(data, t, key, manifest, events, r)
                counts[event, order] += t["qty"]
                reason = "已核对" if t["fee"] is not None else "缺费用"
            rows.append(dict(**t, run=manifest["run"], event=event, from_key=key,
                             decision=r["version_by"] if key else None, version=r["version"] if key else None,
                             cancel_pending=r["cancel_pending"] if r else None, reconciliation=reason))
        require(not binary.read(1), "extra uniform records")
    require(all(n == expected[k]["delta_qty"] for k, n in counts.items()), "uniform quantity mismatch")
    ready = bool(rows) and all(t["from_key"] and t["fee"] is not None for t in rows) and counts.keys() == expected.keys()
    return rows, ready


def changes(row):
    """Decompose the change in signed (fair - opposite) using ONE denominator, the current fair."""
    k, t, last = row["key"], row["test"], row["previous_pass"]
    model = row["model"] or {}
    before, after = model.get("previous_drivers"), drivers(model)
    if not (last and t):
        return {}
    unit = k["side"]*1e4/t["fair"]
    out = {"对侧一档": -(t["opposite"]-last["opposite"])*unit}
    if not (before and after):
        out["FairPrice"] = (t["fair"]-last["fair"])*unit
        return out

    def pieces(d):
        x = d["terms_bp"]
        return [1e4, sum(x[:12]), sum(x[12:]), max(-10, min(10, sum(x)))-sum(x),
                d["basis_bp"], d["spot_bp"], d["us_bp"], d.get("shared_bp", 0.)]

    labels = ("Binance mid", "micro_trend", "cross_section", "限幅", "Basis", "Spot", "US", "Shared FairPrice")
    for label, a, b in zip(labels, pieces(before), pieces(after)):
        out[label] = unit*1e-4*(after["mid"]*b-before["mid"]*a)
    require(near(sum(out.values()), unit*((t["fair"]-t["opposite"])-(last["fair"]-last["opposite"]))),
            "previous price cannot be reconciled")
    return out


def sensitivity(row):
    """Remove one input group at a time, keeping other inputs and coefficients fixed."""
    k, t, d = row["key"], row["test"], drivers(row["model"])
    if not (t and d) or k["action"] == "invalidate":
        return []
    x = d["terms_bp"]
    s, b = k["side"], d["basis_bp"]
    groups = {"micro_trend": (sum(x[:12]), 0), "cross_section": (sum(x[12:]), 0),
              "Spot": (0, d["spot_bp"]), "US": (0, d["us_bp"]),
              "Shared FairPrice": (0, d["shared_bp"])}
    transition = []
    for name, (raw, adjustment) in groups.items():
        if not (raw or adjustment):
            continue
        bp = max(-10, min(10, sum(x)-raw))+b+d["spot_bp"]+d["us_bp"]+d["shared_bp"]-adjustment
        fair = d["mid"]*(1+bp*1e-4)
        failed = 0
        if s*(fair-t["opposite"])*1e4/fair <= t["min_clear_bp"]:
            failed |= 128
        if s*1e4*(fair-t["touch"])/fair-t["maker_bp"] <= t["buffer_bp"]:
            failed |= 256
        failed |= t["failed"] & 512
        mask = row["price_checks"]
        if bool(failed & mask) != bool(t["failed"] & mask):
            transition.append(name)
    return transition


def at_rest(row):
    t, px, s = row["test"], row["old_price"], row["key"]["side"]
    if not t or px is None:
        return {}
    h, fee = t["hedge_touch"], t["maker_bp"]
    return dict(rest_local_bp=s*1e4*(t["fair"]-px)/t["fair"]-fee,
                rest_hedge_bp=s*1e4*(h-px)/px-(fee+t.get("hedge_maker_bp",fee)*h/px))


def original_still_passes(row):
    k, test = row["key"], row["test"]
    if k["action"] != "cancel" or k["role"] != "entry" or not test or row["old_price"] == test["touch"]:
        return None
    return (test["fair_clear_bp"] > test["min_clear_bp"]
            and min(at_rest(row).values()) > test["buffer_bp"])


def fmt(x, digits=4):
    return "—" if x is None else f"{x:.{digits}f}"


def explain(row, events):
    k, t, last, model = row["key"], row["test"] or {}, row["previous_pass"] or {}, row["model"] or {}
    action, role, primary = k["action"], k["role"], k["primary"]
    msg = [REASONS[primary]]
    if action == "retain":
        msg = ["追价后的对冲余量不足，保留原价和当前版本，未发送请求"]
    if action == "invalidate":
        msg.append(model.get("status", ""))
    if action == "amend":
        msg.append(f'{row["old_price"]:.10g} → {row["proposed_price"]:.10g}')
    if row["paper"]:
        p = row["paper"]
        msg.append(f'净仓 {p["net"]}，本单余量 {p["remaining"]}，预算 {p["budget"]}')
    if t and action != "invalidate":
        for i, (measure, bound, label) in enumerate(MEASURES):
            if not (row["price_checks"] & (128 << i)):
                continue
            if action == "cancel" and not (t["failed"] & (128 << i)):
                continue
            prev = fmt(last[measure])+" → " if last else ""
            relation = ">" if t[measure] > t[bound] else "≤"
            msg.append(f'{label} {prev}{fmt(t[measure])} {relation} {fmt(t[bound])} bp')
    out = dict(**k, venue_name=VENUES[k["venue"]], version_by=row["version_by"],
               causes="|".join(row["causes"]), explanation="。".join(msg),
               quote_seq=row["quote_seq"], previous_pass_seq=row["previous_pass_seq"],
               old_price=row["old_price"], proposed_price=row["proposed_price"], from_key=row["from_key"],
               changed_gate="|".join(sensitivity(row)), old_price_pass=original_still_passes(row), **at_rest(row))
    for prefix, test in (("entry", events[k["opened_by"]]["test"]), ("version", events[row["version_by"]]["test"]),
                         ("last", last), ("now", t)):
        for name in ("fair", "touch", "opposite", "hedge_touch", "fair_clear_bp", "local_bp", "hedge_bp",
                     "maker_bp", "hedge_maker_bp", "buffer_bp", "min_clear_bp"):
            out[f"{prefix}_{name}"] = (test or {}).get(name)
    out.update(shared_drivers(model))
    adj = model.get("decision_fair") or {}
    for field in ("spot_bp", "us_bp", "sources", "labels"):
        out[field] = adj.get(field)
    if t and k["role"] == "entry":
        out.update({"delta_"+label+"_bp": value for label, value in changes(row).items()})
    out.update(model_status=model.get("status"), basis_bp=model.get("basis_bp"),
               spot_status=(model.get("spot") or {}).get("status"), us_status=(model.get("us_model") or {}).get("status"),
               overlay_ready=adj.get("weights") is not None, pricing_run=model.get("pricing_run"),
               pricing_seq=model.get("pricing_seq"), pricing_us=model.get("pricing_us"),
               online_bp=(model.get("prediction") or {}).get("online_bp"),
               queue_estimate=(row["queue_before"] or {}).get("proportional"))
    return out


def table(headers, rows):
    def cell(v):
        return escape(str(v)) if v is not None else "—"
    return ("<table><thead><tr>"+"".join("<th>"+cell(h)+"</th>" for h in headers)+"</tr></thead><tbody>"
            +"".join("<tr>"+"".join("<td>"+cell(v)+"</td>" for v in row)+"</tr>" for row in rows)+"</tbody></table>")


def card(row, info, factors):
    k, m, t = row["key"], row["model"] or {}, row["test"]
    title = f'#{k["decision"]}　{LABELS[k["action"]]}　{info["explanation"]}'
    content = [f'<section><h3>{escape(title)}</h3>']
    if k["role"] == "protect":
        content.append(f'<p>IOC 限价 {row["proposed_price"]:.10g}，本次按对侧一档选所，定价因子未参与选择。</p>')
    if len(row["causes"]) > 1:
        content.append("<p>同时命中　"+" · ".join(REASONS[c] for c in row["causes"][1:])+"</p>")
    content.append(f'<small>初报 #{k["opened_by"]}　当前版本由 #{row["version_by"]} 生效　行情序号 {row["quote_seq"]}　'
                   f'上次通过 {row["previous_pass_seq"] if row["previous_pass_seq"] is not None else "—"}　'
                   f'{"行情 μs "+str(k["time_us"]) if k["time_us"] else "演练事件 "+str(row["paper"]["event"])}</small>')
    if row["paper"] and k["action"] == "retain":
        content.append(f'<p>不发请求，后续成交仍归生效决策 #{row["version_by"]}。</p>')
    if row["paper"] and k["action"] != "retain":
        qty = info["fill_qty_pending_cancel"] if k["action"] == "cancel" else info["fill_qty_by_effective_order"]
        label = "撤单在途回报增量" if k["action"] == "cancel" else "归到本版本的成交量"
        content.append(f'<p>{label} {qty}　按开仓归集的配对净额 {fmt(info.get("paired_net_opening_only"))}</p>')
        if info["ambiguous_qty"]:
            content.append(f'<p>另有 {info["ambiguous_qty"]} 份在改单未确认时回报，无法判定成交版本。</p>')
    if t:
        data = []
        for name, label in (("entry", "首次报单"), ("version", "生效版本"), ("last", "上次通过"), ("now", "当前复核")):
            if info[name+"_fair"] is None or (name == "version" and k["version"] == 1):
                continue
            if k["action"] == "place" and name != "now":
                continue
            data.append([label]+[fmt(info[name+"_"+x], 6) for x in ("fair", "touch", "opposite", "hedge_touch")]+[
                fmt(info[name+"_"+metric]) if row["price_checks"] & (128 << i) else "未使用"
                for i, (metric, _, _) in enumerate(MEASURES)])
        content.append(table(["时点", "FairPrice", "参与价", "对侧一档", "Binance", "穿价 bp", "本所 bp", "对冲 bp"], data))
        if row["old_price"] is not None and t["touch"] != row["old_price"]:
            diag = f'原挂价 {row["old_price"]:.10g}，本所余量 {fmt(info["rest_local_bp"])} bp'
            if k["role"] == "entry":
                diag += f'，对冲余量 {fmt(info["rest_hedge_bp"])} bp'
            why = "原挂价仍满足全部价格条件。" if k["action"] == "retain" else "规则按最新一档复核。按原挂价另算仅供诊断。"
            content.append("<p>"+why+diag+"。</p>")
        if k["role"] == "entry" and (diff := changes(row)):
            content.append("<p>自上次通过，穿价变化的分解（统一按当前 FairPrice 计 bp）</p>"+
                           table(list(diff), [[fmt(value) for value in diff.values()]]))
    if m and k["role"] != "protect":
        adj = m.get("decision_fair") or {}
        content.append(f'<small>Basis {fmt(m["basis_bp"])} bp　Spot {fmt(adj.get("spot_bp"))} bp　'
                       f'US {fmt(adj.get("us_bp"))} bp　独立去掉后会改变价格检查结果的组　'
                       f'{info["changed_gate"] or "无或不适用"}</small>')
        if adj:
            weights = adj["weights"]
            spot = (m.get("spot") or {}).get("residual_bp")
            us = m.get("us_model") or {}
            inc = us.get("us_adjustment_bp")
            signal = inc*k["side"] if inc is not None and us.get("status") == "active" else None
            content.append(f'<p>增量热身　{adj["labels"]} 个成熟样本　{"已参与" if weights else "沿用基础价"}</p>')
            signals = []
            for i, (name, raw, field) in enumerate((("Spot", spot, "spot_bp"), ("US", signal, "us_bp"))):
                if adj["sources"] & (1 << i):
                    weight = weights[i] if weights else None
                    value = raw if not i else min(25., max(-25., raw))
                    signals.append([name, fmt(value), fmt(weight), fmt(adj[field], 7)])
                    factors.append(dict(run=k["run"], decision=k["decision"], order=k["order"], factor=name,
                                        value=value, weight=weight, term_bp=adj[field], change_bp=None))
            content.append(table(["增量", "价格方向输入 bp", "权重", "生效贡献 bp"], signals))
        if m["terms_bp"]:
            x, terms = m["inputs"], m["terms_bp"]
            values = x["micro_trend"]+[x["bn_basket_imbalance"], x["bn_basket_momentum"]]
            previous = (m.get("previous_drivers") or {}).get("terms_bp")
            terms_table = []
            for i, (name, v, bp) in enumerate(zip(NAMES, values, terms, strict=True)):
                delta = bp-previous[i] if previous else None
                factors.append(dict(run=k["run"], decision=k["decision"], order=k["order"], factor=name,
                                    value=v, weight=m["coefficients"][i], term_bp=bp, change_bp=delta))
                terms_table.append([name, fmt(v, 7), fmt(m["coefficients"][i], 7), fmt(bp, 7), fmt(delta, 7)])
            content.append(f'<details><summary>定价因子　限幅前 {fmt(sum(terms))} bp　限幅后 {fmt(m["prediction"]["online_bp"])} bp</summary>'
                           +table(["因子", "当时输入", "在线权重", "贡献 bp", "相对上次通过 Δbp"], terms_table)+"</details>")
    elif k["role"] != "protect":
        content.append("<small>外部给定 FairPrice，缺少模型输入。</small>")
    content.append('<details><summary>完整证据与 from_key</summary><pre>'+
                   escape(json.dumps(row, ensure_ascii=False, indent=2))+"</pre></details></section>")
    return "".join(content)


def write_csv(path, rows):
    if rows:
        columns = dict.fromkeys(key for row in rows for key in row)
        with path.open("w", encoding="utf-8-sig", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)


STYLE = """
body{font:15px/1.6 system-ui,sans-serif;background:#f4f6f8;color:#172d40;max-width:1160px;margin:2em auto;padding:0 16px}
h1{margin-bottom:0}small{color:#456174}article,section{padding:10px 16px;border-radius:10px;overflow:auto}
article{scroll-margin-top:76px;background:white;margin:8px 0;border:1px solid #dce4ec}section{border-top:1px solid #e4ecf1}
h3,summary{font-size:15px;font-weight:600;color:#075d65;cursor:pointer}table{display:block;overflow:auto;border-collapse:collapse;font-variant-numeric:tabular-nums}
td,th{text-align:right;padding:4px 10px;border-bottom:1px solid #dde4ea;white-space:nowrap}td:first-child,th:first-child{text-align:left}
summary{padding:6px}input{font:inherit;padding:8px;width:min(95%,560px);border:1px solid #adc5d0;border-radius:6px}
pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px}nav{position:sticky;top:0;padding:12px 0;background:#f4f6f8}
"""


def generate(root, out, fills=None):
    manifest, events, orders = load(root)
    paper = manifest["mode"] == "paper"
    expected = reports(root, events) if paper else {}
    facts, ready = execution_rows(root, manifest, events, expected) if paper else ([], False)
    timeline = defaultdict(list)
    if paper:
        for record in read_lines(root/"reports.jsonl"):
            meta = record.get("account") or {}
            timeline[record["order"]].append([record["event"], record.get("exchange_id"), record["state"],
                                              record.get("reported_price"), record["version"], record["version_by"],
                                              record["delta_qty"], record["cum_qty"], record["cancel_pending"],
                                              "未确定" if record["ambiguous_version"] else "已确定",
                                              meta.get("event_us"), meta.get("recv_us")])
    require(not (facts and fills), "cannot mix TradeLite with external fills")
    if ready:
        pairs, residual = pair_rows(sorted(facts, key=lambda t: (t["event"], t["trade_us"])), manifest, events, expected)
    else:
        pairs, residual = pair_fills(fills, manifest, events, expected) if fills else ([], [])
    reconciled = bool(fills or ready)
    net = sum((p["net"] for p in pairs), Decimal(0)) if pairs else None
    tally = Counter(e["key"]["action"] for e in events.values())
    causes = Counter(e["key"]["primary"] for e in events.values() if e["key"]["action"] == "cancel")
    stats = dict(mode=manifest["mode"], run=manifest["run"], decisions=len(events), orders=len(orders),
                 actions=dict(tally), primary_cancels=dict(causes), simultaneous_cancels=sum(
                     e["key"]["action"] == "cancel" and len(e["causes"]) > 1 for e in events.values()),
                 paired_net=str(net) if net is not None else None, residual_lots=len(residual) if reconciled else None)
    status = ("纸面订单演练 · 成交与费用为外部模拟输入" if fills else "纸面订单演练 · 未提供成交价与费用") if paper else "行情探针 · 无订单回报，不计算成交与盈亏"
    if facts or (not fills and any(r.get("account") for r in expected.values())):
        verified = {(t["event"], t["order"]) for t in facts if t["from_key"]}
        stats["unmatched_deltas"] = len(expected.keys()-verified)
        stats.update(trade_lite=len(facts), execution_checks=dict(Counter(t["reconciliation"] for t in facts)),
                     executions_complete=ready)
        status = "纸面账户演练 · " + ("逐笔成交与费用已核对" if ready else "成交、归属或费用不全，不计算盈亏")
    html = [f'<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>fair_cross 逐单复盘</title><style>{STYLE}</style>'
            f'<h1>报单与撤单依据</h1><p>{status}　Run {manifest["run"]}　参数 {manifest["revision"]}</p>',
            table(["报单", "改单", "撤单", "其中多条件撤单", "数据失效", "已配对净额"],
                  [[tally["place"], tally["amend"], tally["cancel"], stats["simultaneous_cancels"], tally["invalidate"], net]]),
            "<p>主因按规则优先级排列。同帧命中的条件无法判断时间先后。因子贡献表示对定价的影响，撤单避损需另做反事实回放。</p>"]
    stats["old_price_pass"] = sum(bool(original_still_passes(e)) for e in events.values())
    if manifest.get("retain_original"):
        html.append(f'<p>保留原价对照已开启，共 {tally["retain"]} 次进入保留状态。进入该状态时不发送改撤请求。</p>')
    if tally["cancel"]:
        html.append("<p>撤单主因　"+" · ".join(f"{REASONS[name]} {num}" for name, num in causes.most_common())+
                    f'。其中 {stats["old_price_pass"]} 次以原挂价重算仍通过全部首腿价格检查。</p>')
    if stats.get("unmatched_deltas"):
        html.append(f'<p>尚有 {stats["unmatched_deltas"]} 条订单增量缺少完整且归属明确的逐笔成交。</p>')
    if facts:
        html.append("<h3>逐笔成交与报撤关联</h3>"+table(
            ["订单", "成交号", "场所", "生效决策", "在途撤单", "成交价", "份数", "费用", "角色", "核对"],
            [[t["order"], t["trade_id"], VENUES[t["venue"]], t["decision"], t["cancel_pending"], t["price"],
              t["qty"], t["fee"], "Maker" if t["maker"] else "Taker", t["reconciliation"]] for t in facts]))
    if pairs:
        html.append(table(["开仓决策", "配平决策", "开仓撤单在途", "配平撤单在途", "数量", "毛额", "费用", "配对净额"],
                          [[p["open_decision"], p["close_decision"], p["open_cancel"], p["close_cancel"], p["qty"],
                            p["gross"], p["fees"], p["net"]] for p in pairs]))
    if residual:
        html.append(f'<p>尚有 {len(residual)} 笔未配平余量及对应费用，详见 residual.csv。</p>')
    nav_index = len(html)
    if stats["old_price_pass"]:
        html.append('<button id="rest">只看原价仍通过</button>　<button id="all">显示全部</button>')
    html.append('<nav><input id="q" placeholder="按订单号、标的、场所、动作、原因筛选，例如 XAU bitget 撤单"> <span id="n"></span></nav>')
    factors, decisions = [], []
    for oid, rows in orders.items():
        k = rows[0]["key"]
        sym = manifest["assets"][k["asset"]]
        labels = " · ".join(LABELS[r["key"]["action"]] for r in rows)
        title = f'订单 {oid}　{sym}　{VENUES[k["venue"]]}　{"买" if k["side"] > 0 else "卖"}　{LABELS[k["role"]]}　{labels}'
        last_key = rows[-1]["key"]
        title += "　"+("新一档对冲余量不足，原价仍通过" if last_key["action"] == "retain" else REASONS[last_key["primary"]])
        if any(original_still_passes(r) for r in rows):
            title += "　【原价仍通过】"
        search = title+" "+" ".join(c+" "+REASONS[c] for r in rows for c in r["causes"])
        html.append(f'<article id="order-{oid}" data-x="{escape(search.lower())}"><details><summary>{escape(title)}</summary>')
        for row in rows:
            info = explain(row, events)
            info["symbol"] = sym
            if paper:
                info.update(row["paper"])
                info.pop("books")
                seq = info["decision"]
                info["fill_qty_by_effective_order"] = sum(r["delta_qty"] for r in expected.values()
                                                          if r["version_by"] == seq and not r["ambiguous_version"])
                info["fill_qty_pending_cancel"] = sum(r["delta_qty"] for r in expected.values() if r["cancel_pending"] == seq)
                info["ambiguous_qty"] = sum(r["delta_qty"] for r in expected.values()
                                            if r["version_by"] == seq and r["ambiguous_version"])
                if reconciled:
                    closing = [p["net"] for p in pairs if p["open_decision"] == seq]
                    info["paired_net_opening_only"] = sum(closing) if closing else None
            decisions.append(info)
            html.append(card(row, info, factors))
        if timeline[oid]:
            html.append("<h3>订单回报</h3>"+table(
                ["事件", "交易所订单号", "状态", "回报价", "版本", "版本来源", "成交增量", "累计", "在途撤单",
                 "版本归属", "交易所事件 μs", "接收 μs"], timeline[oid]))
        html.append("</details></article>")
    groups = []
    for action in ("place", "cancel"):
        sample = [e for e in decisions if e["action"] == action and e["role"] == "entry" and e["online_bp"] is not None]
        if sample:
            groups.append([LABELS[action], len(sample)]+[sum(g in e["changed_gate"].split("|") for e in sample)
                                                          for g in ("micro_trend", "cross_section", "Spot", "US")])
    if groups:
        html.insert(nav_index,
                    "<details><summary>定价敏感性　单独移除哪组贡献会改变价格检查结果</summary>"+
                    table(["首腿", "有因子记录", "micro_trend", "cross_section", "Spot", "US"], groups)+
                    "<p>保持其余读数和系数不变，逐组移除当前贡献。各列可重叠。未启用的输入也会显示为零次。该试算不重训、不改变订单路径。</p></details>")
    html.append(r"""<script>
const q=document.getElementById('q'), items=[...document.querySelectorAll('article')];
document.getElementById('rest')?.addEventListener('click',()=>{q.value='原价仍通过';q.oninput()});
document.getElementById('all')?.addEventListener('click',()=>{q.value='';q.oninput()});
q.oninput=()=>{let hits=0;const parts=q.value.toLowerCase().trim().split(/\s+/);
for(const el of items){el.hidden=!parts.every(term=>el.dataset.x.includes(term));if(!el.hidden)hits++}
document.getElementById('n').textContent=hits+' 笔订单'};q.oninput();
function focusOrder(){
 const id=location.hash.slice(1);
 if(!/^order-[0-9]+$/.test(id))return;
 const el=document.getElementById(id);
 if(!el)return;
 q.value='';q.oninput();el.querySelector('details').open=true;
 el.scrollIntoView({block:'start'});
}
window.addEventListener('hashchange',focusOrder);focusOrder();
</script></html>""")
    out.mkdir(parents=True, exist_ok=False)
    (out/"index.html").write_text("".join(html), encoding="utf-8")
    (out/"summary.json").write_text(json.dumps(stats, indent=2)+"\n")
    for name, rows in (("decisions", sorted(decisions, key=lambda r: r["decision"])), ("factors", factors),
                       ("pairs", pairs), ("residual", residual), ("executions", facts)):
        write_csv(out/(name+".csv"), rows)
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("journal", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--fills", type=Path, help="Optional normalized simulation executions, paper only")
    args = parser.parse_args()
    print(json.dumps(generate(args.journal, args.output, args.fills), indent=2))
