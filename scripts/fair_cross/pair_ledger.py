"""只读重建限时配对。每个盈亏数字必须可由交易所明细和成交增量交叉复算。"""

import argparse
import csv
import json
import math
from collections import Counter, defaultdict
from decimal import Decimal as D
from itertools import groupby
from pathlib import Path
from attribution import unpack, NAMES, REASONS, require, verify_prior_gate, shared_drivers, near

UNIT = 10**8
ACTIONS = ("build", "hedge_open", "unwind", "hedge_close", "emergency_reduce")


def finite(x):
    return type(x) in (int, float) and math.isfinite(x)


def frequency_fields(prefix, triple):
    require(isinstance(triple, (list, tuple)) and len(triple) == 3 and all(map(finite, triple)),
            "invalid Binance frequency")
    re, im, power = triple
    require(power >= 0. and near(re*re + im*im, power), "invalid Binance spectral power")
    return {prefix + "real": re, prefix + "imag": im, prefix + "power": power}


def spectrum_snapshot(discovery):
    """长、短两个窗的原始分量保持独立。真实美股 100 ms 变动缺失时留空。"""
    us = discovery.get("us_move_bp")
    require(us is None or finite(us), "invalid US move")
    out = dict(discovery_us_available=us is not None, discovery_us_move_bp=us)
    spectrum = discovery.get("spectrum")
    if spectrum is not None:
        require(isinstance(spectrum, (list, tuple)) and len(spectrum) == 8
                and all(map(finite, spectrum)) and spectrum[0] >= 0, "invalid Binance spectrum")
        out["binance_spectrum_33ms_energy"], out["binance_spectrum_33ms_net"] = spectrum[:2]
        for period, offset in ((50, 2), (53, 5)):
            out.update(frequency_fields(f"binance_spectrum_{period}ms_", spectrum[offset:offset+3]))
    local = discovery.get("localized")
    if local is not None:
        require(isinstance(local, dict), "invalid localized spectrum")
        for period in (50, 53):
            out.update(frequency_fields(f"binance_localized_{period}ms_", local.get(f"short_{period}")))
        for name in ("power_delta", "haar_energy", "haar_flow", "bid_retreat", "ask_retreat"):
            require(finite(local.get(name)), "invalid localized " + name)
            out["binance_localized_" + name] = local[name]
        require(all(0. <= local[k] <= 1. for k in ("bid_retreat", "ask_retreat")),
                "invalid depth retreat")
    return out


def confirmation_fields(view, evidence, venue):
    """本所 100 ms 中价是跨所确认的代理，不能回填美股外盘字段。"""
    move = view.get("venue_move_bp")
    regime, source = view.get("regime"), view.get("confirmation")
    require(move is None or finite(move), "invalid venue move")
    require(regime in (None, "quiet", "onset", "fading", "mixed"), "invalid discovery regime")
    require(source in (None, "us", "venue", "none"), "invalid confirmation")
    us = evidence["discovery_us_move_bp"]
    require(source != "us" or us is not None, "missing US confirmation")
    require(source != "venue" or (us is None and move is not None), "invalid venue confirmation")
    if regime is not None and "binance_localized_power_delta" in evidence:
        power = evidence["binance_localized_power_delta"]
        change = evidence["binance_localized_haar_energy"]
        if change >= .6 and power >= .1:
            expected = "onset"
        elif change <= -.6 and power <= -.1:
            expected = "fading"
        else:
            expected = "mixed" if abs(change) >= .6 or abs(power) >= .1 else "quiet"
        require(regime == expected, "localized regime mismatch")
    if source is not None:
        rotation = (evidence["binance_rotation"] or 0) + ((evidence["bitget_rotation"] or 0) if venue == 0 else 0)
        direction = (rotation > 0) - (rotation < 0)
        observed = move if us is None else us
        expected = ("venue" if us is None else "us") if observed is not None and observed*direction >= .5 else "none"
        require(source == expected, "confirmation direction mismatch")
    return dict(discovery_venue_move_bp=move, discovery_regime=regime, discovery_confirmation=source)


def spectral_fields(value, index=None):
    """行情保留买卖两个预测，订单里的等待成本已经按首腿方向投影。"""
    if value is None:
        return {}
    require(isinstance(value, dict), "invalid spectral evidence")
    result = {}
    for name in (("labels", "prior_checks") if index is not None else ("prior_checks",)):
        x = value.get(name)
        require(type(x) is int and 0 <= x < 2**64, "invalid spectral " + name)
        result[name] = x
    for name in ("energy_worse_bp", "full_worse_bp", "validated"):
        x = value.get(name)
        if index is not None:
            require(isinstance(x, (list, tuple)) and len(x) == 2, "invalid spectral directions")
            x = x[index]
        require(type(x) is bool if name == "validated" else finite(x), "invalid spectral " + name)
        result[name] = x
    return result


def waiting_fields(prefix, waiting):
    # WaitingCost.spectral 只保存一个 100 ms 预测，旧版未记录选择位时使用长窗。
    local = waiting.get("local_selected", False)
    require(type(local) is bool and waiting.get("localized") is None, "invalid waiting model selection")
    out = {prefix + k: v for k, v in waiting.items() if k != "spectral"}
    spec = spectral_fields(waiting.get("spectral"))
    require(not local or (spec and spec["validated"] and spec["prior_checks"] >= 256
                          and waiting.get("validated")), "invalid selected localized forecast")
    if spec:
        out[prefix + "horizon_ms"] = 100
        out[prefix + "local_selected"] = local
        out[prefix + "model"] = "localized" if local else "spectral"
        out.update({prefix + "spectral_" + k: v for k, v in spec.items()})
    return out


def maker_spectrum(maker, test, evidence, side, maker_buffer):
    """核对同一时刻的 100 ms 对冲预测，逐项还原实际扣减前的边际。"""
    waiting = maker.get("waiting") or {}
    spec = waiting.get("spectral")
    if spec and "at_us" in waiting and waiting["at_us"] == evidence.get("discovery_at_us"):
        if evidence["maker_wait_local_selected"]:
            require("rx_100ms_spectral_labels" in evidence, "missing long-window comparator")
        prefix = "rx_100ms_" + evidence["maker_wait_model"] + "_"
        require(spec["prior_checks"] == evidence.get(prefix + "prior_checks"),
                "maker spectral side or horizon mismatch")
        for name in ("energy_worse_bp", "full_worse_bp"):
            x = evidence.get(prefix + name)
            require(x is not None and near(spec[name], x), "maker spectral side or horizon mismatch")
        require(not spec["validated"] or (evidence[prefix + "validated"]
                and evidence[prefix + "labels"] >= 256 and spec["prior_checks"] >= 256),
                "maker spectral validation mismatch")
    applied = maker.get("spectrum_applied", False)
    extra = maker.get("spectrum_penalty_bp", 0.)
    require(type(applied) is bool and finite(extra) and extra >= 0., "invalid spectrum charge")
    if applied:
        require(extra > 0. and spec and spec["validated"] and spec["prior_checks"] >= 256
                and waiting.get("validated") and maker.get("support", 0) >= 200
                and (maker["discovery_penalty_bp"] == 0. or maker.get("discovery_applied")),
                "unverified spectrum charge")
        require(near(maker["value_bp"], maker["spectrum_value_bp"]), "spectrum value mismatch")
    if spec and maker_buffer is not None and {"loss_bp", "support"} <= maker.keys():
        # 使用合约的 Maker 缓冲。订单 test.buffer_bp 可能另含资金和库存约束。
        ivp = evidence.get("factors_ivp_bp") or 0.
        reserved = max(0., waiting["reference_bp"] - side * ivp + max(0., waiting["shared_cost_bp"]))
        reserved += max(0., maker_buffer) + maker["loss_bp"]
        evidence["maker_reserved_bp"] = reserved
        eligible = waiting["validated"] and maker["support"] >= 200
        baseline = max(0., waiting["worse_bp"] - reserved) if eligible else 0.
        expected = (max(0., spec["full_worse_bp"] - reserved - baseline)
                    if eligible and spec["validated"] and spec["prior_checks"] >= 256 else 0.)
        require(near(maker["discovery_penalty_bp"], baseline) and near(extra, expected),
                "maker risk charge counted twice or missing")
    if "edge_bp" not in maker:
        require(not applied, "missing spectrum edge")
        return
    original = maker.get("discovery_penalty_bp", 0.) if maker.get("discovery_applied") else 0.
    charged = extra if applied else 0.
    before = maker["edge_bp"] + charged
    evidence["maker_edge_before_spectrum_bp"] = before
    evidence["maker_applied_penalty_bp"] = original + charged
    # margin、损耗、同成压力均以首腿边际计。估值还包含成交比例与仓位权重。
    if {"local_bp", "hedge_bp", "buffer_bp"} <= test.keys() and {"cell", "loss_bp", "joint_bp"} <= maker.keys():
        margin = min(test["local_bp"], test["hedge_bp"]) - test["buffer_bp"]
        base = margin + (0.5 if maker["cell"] >= 288 else 0.) - maker["loss_bp"] - maker["joint_bp"]
        require(near(base, before + original), "maker risk charge counted twice or missing")


def signal(row, session):
    a = row["intent"]
    k = unpack(bytes.fromhex(row["from_key"]))
    require(
        k == a["key"] and k["source"] == 3 and k["run"] == session["run"],
        "key mismatch",
    )
    t = a["test"] or {}
    pair = a["pair"]
    p = row.get("evidence") or {}
    factors = p.get("online_terms_bp")
    leg = (p.get("price") or {}).get(("bitget", "gate", "bn")[k["venue"]]) or {}
    require(
        pair["action"] in ACTIONS and (factors is None or len(factors) == len(NAMES)),
        "invalid factor count or action",
    )
    detail = None
    if k["action"] == "cancel" and k["reasons"] & 1:
        limit = a["sizing"]["limit"]
        locks = pair.get("open_lock") or {}
        reasons = []
        if pair["action"] == "build":
            for mask, label in (
                ("unimmr", "UniMMR Open Lock"),
                ("no_margin", "无可用保证金"),
                ("unknown", "账户风险字段不全"),
            ):
                bits = locks.get(mask, 0)
                require(type(bits) is int and 0 <= bits <= 7, "invalid account risk mask")
                for venue, name in enumerate(("Bitget", "Gate", "Binance RX")):
                    if bits & (1 << venue):
                        reasons.append(f"{name} {label}")
        if reasons:
            detail = "、".join(reasons) + "，撤回新增库存"
        # 封口账本保留成交时的真实决策原因。
        elif pair["action"] == "build" and pair.get("account_window"):
            detail = "账户核验临近到期，撤回新增库存"
        elif limit == "stale_book":
            detail = "盘口超过有效期"
        elif a["sizing"]["lots"] < a["remaining"]:
            detail = "风控可报量低于余量 · " + limit
        elif k["role"] == "entry" and a["remaining"] > pair["signal_cap"]:
            detail = "信号允许量低于挂单余量"
    # 只取这一侧实际可见的价格增量。撤单若来自风控，保留观察值但不改写原因位。
    references = leg.get("decision_fair")
    overlay = {}
    if references:
        ref = references[0 if k["side"] == 1 else 1]
        overlay = dict(overlay_sources=ref["sources"], overlay_labels=ref["labels"],
                       overlay_ready=ref["weights"] is not None, spot_bp=ref["spot_bp"],
                       sip_bp=ref["us_bp"], reference_fair=ref["fair"])
    # 信号快照只记录事前条件。整组估值与交易所现金流分栏。
    evidence = {}
    for tag, fields in (("spread", ("intraday", "slow_bp", "deviation_bp", "regime", "width_bp", "selected")),
                        ("round_trip", ("entry_bp", "close_maker_bp", "close_taker_bp",
                                        "maker_bp", "taker_bp", "funding_reserve_bp",
                                        "depth_ok", "clears", "applied"))):
        values = pair.get(tag)
        if values:
            evidence.update({tag + "_" + name: values.get(name) for name in fields})
    controls = a.get("signals") or {}
    for group in ("factors", "maker", "fifo", "sweep", "through"):
        for name, value in (controls.get(group) or {}).items():
            if group == "maker" and name == "waiting":
                evidence.update(waiting_fields("maker_wait_", value or {}))
            else:
                evidence[group + "_" + name] = value
    # 决策快照按 from_key 原方向展开。只标记实际改变挂单价值的增量。
    evidence.update(shared_drivers(p.get("price") or {}))
    discovery = (p.get("price") or {}).get("discovery") or {}
    if discovery:
        evidence["discovery_at_us"] = discovery["at_us"]
        evidence.update(spectrum_snapshot(discovery))
        for name in ("binance", "bitget"):
            flow = discovery.get(name) or {}
            for field in ("source_us", "rotation", "strength", "refill_bid", "refill_ask"):
                evidence[name + "_" + field] = flow.get(field)
        evidence["bitget_100ms_bp"] = discovery.get("bitget_100ms_bp")
        evidence["bitget_16ms_bp"] = discovery.get("bitget_16ms_bp")
        if k["venue"] < 2:
            pair_view = discovery["pairs"][k["venue"]] or {}
            for field, value in (pair_view.get("minute") or {}).items():
                evidence["discovery_" + field] = value
            evidence["discovery_deviation_bp"] = pair_view.get("deviation_bp")
            evidence.update(confirmation_fields(pair_view, evidence, k["venue"]))
            for h in ("rx_16ms", "rx_100ms"):
                head = pair_view.get(h)
                if head:
                    evidence[h + "_prior_checks"] = head["prior_checks"]
                    index = int(k["side"] < 0)
                    for field in ("worse_bp", "reference_bp", "common_bp", "flow_bp", "venue_bp", "validated"):
                        evidence[h + "_" + field] = head[field][index]
                    for model in ("spectral", "localized"):
                        spec = spectral_fields(head.get(model), index)
                        evidence.update({f"{h}_{model}_{name}": x for name, x in spec.items()})
    waiting = (a.get("hedge_review") or {}).get("waiting")
    if waiting:
        evidence.update(waiting_fields("hedge_wait_", waiting))
    maker = controls.get("maker") or {}
    if "spectrum_applied" in maker or (maker.get("waiting") or {}).get("spectral"):
        buffer = session["plan"]["assets"][k["asset"]]["contracts"][k["venue"]].get("maker_buffer_bp")
        maker_spectrum(maker, t, evidence, k["side"], buffer)
    if detail is None and k["action"] == "cancel" and k["primary"] == "maker_value" and "edge_bp" in maker:
        before = evidence.get("maker_edge_before_spectrum_bp", maker["edge_bp"])
        if maker.get("spectrum_applied") and maker["edge_bp"] <= 0 < before:
            detail = ("短时" if evidence["maker_wait_local_selected"] else "") + "频谱增量耗尽新增库存边际"
        elif maker.get("discovery_applied") and before <= 0 < before + maker["discovery_penalty_bp"]:
            detail = "预计 Binance 对冲报价恶化耗尽新增库存边际"
    if controls.get("parent_decision") is not None:
        evidence["parent_decision"] = controls["parent_decision"]
    execution = a.get("execution")
    if detail is None and execution and execution["applied"] and k["action"] == "cancel":
        detail = {"adverse_touch": "分所盘口预测耗尽首腿余量",
                  "poor_coverage": "RX 配平后预计费后价差为负"}.get(execution["advice"])
    return dict(
        **overlay,
        **evidence,
        **({"execution": execution} if execution is not None else {}),
        remaining=a.get("remaining"),
        limit=a["sizing"].get("limit"),
        risk_detail=detail,
        decision=k["decision"],
        opened_by=k["opened_by"],
        time_us=k["time_us"],
        venue=k["venue"],
        symbol=session["plan"]["assets"][k["asset"]]["symbol"],
        side=k["side"],
        action=k["action"],
        role=k["role"],
        leg=pair["action"],
        primary=k["primary"],
        reasons=[r for j, r in enumerate(REASONS) if k["reasons"] & (1 << j)],
        trigger=(a.get("hedge_review") or {}).get("trigger"),
        pair_edge_bp=(a.get("hedge_review") or {}).get("pair_edge_bp"),
        reduce=a["sizing"]["reduce_only"],
        anchor_reduce=a["sizing"]["anchor_reduce_only"],
        requested_price=a["price"],
        delivered=row["delivered"],
        local_bp=t.get("local_bp"),
        hedge_bp=t.get("hedge_bp"),
        clear_bp=t.get("fair_clear_bp"),
        fair=t.get("fair"),
        basis_bp=leg.get("basis_bp"),
        required_bp=pair["required_bp"],
        funding_cost_bp=pair["funding_cost_bp"],
        utilization=pair["utilization"],
        occupied=pair["occupied"],
        capacity=pair["capacity"],
        signal_cap=pair["signal_cap"],
        terms_bp=factors,
    )


def cash(row):
    return -row["side"] * D(row["qty"]) * D(row["price"])


def summarize(c, asset, positions):
    rows = c["fills"]
    require(rows and (rows[0]["leg"] == "build" or rows[0].get("early_parent") is not None),
            "cycle must start with a satellite entry or its RX prehedge")
    first = rows[0]
    v = first.get("early_parent", first["venue"])
    side = -first["side"] if "early_parent" in first else first["side"]
    legs = defaultdict(list)
    for r in rows:
        x = r["leg"]
        if x != "emergency_reduce":
            require(
                r["venue"] == (v if x in ("build", "unwind") else 2)
                and r["side"] == side * (1 if x in ("build", "hedge_close") else -1),
                "route mismatch",
            )
        legs[x].append(r)

    def qty(x):
        return sum((D(r["qty"]) for r in legs[x]), D(0))

    def matched(x, y):
        q = min(qty(x), qty(y))
        if not q:
            return D(0)
        return sum(sum(map(cash, legs[l])) / qty(l) * q for l in (x, y))

    q = qty("build")
    notional = abs(sum(map(cash, legs["build"])))
    paired = any(p["paired_atoms"] and not p["net_atoms"] for p in c["curve"])
    hard = any(r["leg"] == "emergency_reduce" for r in rows)
    rx_triggers = sorted(
        {
            r["trigger"] or "unknown"
            for r in rows
            if r["venue"] == 2
            and r["leg"] != "emergency_reduce"
            and r["role"] == "protect"
        }
    )
    flat = not any(positions)
    normal = flat and paired and not hard and all(qty(x) == q for x in ACTIONS[:4])
    status = (
        "open"
        if not flat
        else "protected"
        if normal and any(t != "pair_edge" for t in rx_triggers)
        else "natural"
        if normal
        else "emergency"
        if paired
        else "unpaired"
    )
    lo = min(r["time_ms"] for r in rows) * 1000
    hi = max(r["time_ms"] for r in rows) * 1000 + 999
    # 快照早于首次持仓时也不外推下一期。未取得结算证据时保留现金流，不报净利。
    funding_known = all(
        asset["contracts"][i].get("funding", {}).get("next_us", 0) > hi
        for i in {r["venue"] for r in rows}
    )
    fees = sum(D(r["charge"]) for r in rows)
    rebate = sum(D(r["rebate"]) for r in rows)
    rx_rebate = sum((D(r["rebate"]) for r in rows if r["venue"] == 2), D(0))
    gross = sum(map(cash, rows))
    entry, exit = matched("build", "hedge_open"), matched("unwind", "hedge_close")
    net = gross + rebate - fees if flat and funding_known and not rx_rebate else None
    # 只有 RX 先成的孤腿也要入账。以已成交的 RX 开仓名义为分母，保留完整现金流。
    if not q:
        require("early_parent" in first and qty("hedge_open") > 0, "missing first fill")
        notional = abs(sum(map(cash, legs["hedge_open"])))
        status = "orphan_closed" if flat else "orphan_open"
    ref = notional / (q or qty("hedge_open"))
    for p in c["curve"]:
        p["inventory"] = [float(x * ref / UNIT) for x in p["base_atoms"]]
        p["net"] = float(p["net_atoms"] * ref / UNIT)
        p["paired"] = float(p["paired_atoms"] * ref / UNIT)
    c.update(
        symbol=asset["symbol"],
        satellite=v,
        side=side,
        status=status,
        rx_ioc=rx_triggers,
        paired=paired,
        emergency=hard,
        start_us=lo,
        end_us=hi if flat else None,
        ref_price=str(ref),
        notional=str(notional),
        peak_net=max(abs(p["net"]) for p in c["curve"]),
        peak_pair=max(p["paired"] for p in c["curve"]),
        gross=str(gross) if flat else None,
        entry_spread=str(entry),
        exit_spread=str(exit),
        other=str(gross - entry - exit) if flat else None,
        fee=str(fees),
        rebate=str(rebate),
        pending_rx_rebate=str(rx_rebate),
        funding="0" if funding_known else None,
        net=str(net) if net is not None else None,
        bp=float(net * 10000 / notional) if net is not None else None,
    )


def audit(session, events, fills):
    e = events[-1]
    require(
        e.get("mode") == "trial"
        and e["trading"]
        and e["run"] == session["run"]
        and e["start"] > 0,
        "unsealed or simulated",
    )
    orders = {}
    signals = {}
    updates = {}
    prior_gate = []
    counts = Counter()
    frames = []
    pos = [0] * 3
    cycles = []
    c = None
    for row in events[:-1]:
        what = row["event"]
        if what == "intent":
            s = signal(row, session)
            k = row["intent"]["key"]
            i = k["decision"]
            require(i not in signals, "reused decision")
            signals[i] = s
            oid = (k["venue"], k["order"])
            if k["action"] == "place":
                require(k["opened_by"] == i and oid not in orders, "reused client key")
                orders[oid] = i
            require(orders.get(oid) == k["opened_by"], "unknown order")
            continue
        if what == "private":
            if row.get("prior_flat"):
                prior_gate.append(row)
            else:
                updates.setdefault(row["seq"], (row["venue"], row["order"]))
        if what != "inventory":
            continue
        i = row["seq"]
        v = row["venue"]
        new = row["base_atoms"]
        delta = new[v] - pos[v]
        asset = row["asset"]
        require(
            i == len(frames) + 1
            and delta
            and all(
                p == n or k == v for k, (p, n) in enumerate(zip(pos, new, strict=True))
            ),
            "missing or mixed inventory delta",
        )
        paired = min(abs(new[2]), sum(abs(n) for n in new[:2] if n * new[2] < 0))
        require(
            sum(new) == row["net_atoms"] and paired == row["paired_atoms"],
            "unbalanced inventory",
        )
        src = signals.get(row["decision"])
        origin = orders.get(updates.get(i)) if not row["via_query"] else None
        if origin is None and src:
            origin = src["opened_by"]
        require(
            origin and (not src or src["opened_by"] == origin), "ambiguous fill owner"
        )
        s = signals[origin]
        require(
            s["delivered"]
            and s["venue"] == v
            and s["side"] * delta > 0
            and s["symbol"] == session["plan"]["assets"][asset]["symbol"],
            "wrong direction or asset",
        )
        if not any(pos):
            c = dict(number=len(cycles) + 1, asset=asset, curve=[], fills=[])
            cycles.append(c)
        require(c and c["asset"] == asset, "more than one active pair")
        p = dict(
            seq=i,
            at=row["at"],
            base_atoms=new,
            net_atoms=sum(new),
            paired_atoms=paired,
            decision=row["decision"],
            opened_by=origin,
            venue=v,
            via_query=row["via_query"],
        )
        c["curve"].append(p)
        frames.append(p)
        counts[origin] += abs(delta)
        pos = new
    verify_prior_gate(prior_gate, e)
    require(
        len(frames) == e["filled_increments"] and (not any(pos) or not e["flat_local"]),
        "seal mismatch",
    )
    facts = defaultdict(list)
    for r in fills:
        i = r["opened_by"]
        require(i in counts, "execution without inventory")
        s = signals[i]
        require(
            all(r[k] == s[k] for k in ("side", "venue", "symbol"))
            and e["start"] - 2_000_000 <= r["time_ms"] * 1000 <= e["ended"] + 2_000_000,
            "unexpected trade identity or time",
        )
        require(
            D(r["qty"]) > 0
            and D(r["price"]) > 0
            and D(r["charge"]) >= 0
            and D(r["rebate"]) >= 0,
            "invalid trade",
        )
        x = s["leg"]
        early = {}
        if s["primary"] in ("early_maker", "price_through") and s["role"] == "hedge":
            parent = signals.get(s.get("parent_decision"))
            require(parent and parent["venue"] in (0, 1) and parent["leg"] == "build"
                    and parent["symbol"] == s["symbol"] and parent["side"] == -s["side"]
                    and parent["delivered"] and parent["time_us"] <= s["time_us"]
                    and parent["primary"] != "taker_first" and s["venue"] == 2
                    and s["role"] == "hedge" and x == "hedge_open", "bad early pairing")
            early["early_parent"] = parent["venue"]
        sweep = s["primary"] == "taker_first"
        require(not sweep or (x == "build" and s["venue"] < 2), "wrong IOC entry")
        require(
            (x in ("unwind", "hedge_close", "emergency_reduce")) == s["reduce"],
            "reduce-only violation",
        )
        if x in ("build", "unwind"):
            require(
                s["venue"] != 2
                and s["role"] == "entry"
                and s["anchor_reduce"] == s["reduce"]
                and r["liquidity"] == ("taker" if sweep else "maker"),
                "wrong satellite or liquidity",
            )
        elif x == "emergency_reduce":
            require(s["role"] == "protect", "bad emergency")
        else:
            require(
                s["venue"] == 2 and s["role"] in ("hedge", "protect"), "non-RX hedge"
            )
        require(
            r["liquidity"] in (None, "taker" if sweep or s["role"] == "protect" else "maker"),
            "liquidity conflict",
        )
        facts[i].append(
            {
                **{
                    k: r[k]
                    for k in (
                        "opened_by",
                        "venue",
                        "symbol",
                        "side",
                        "time_ms",
                        "qty",
                        "price",
                        "charge",
                        "rebate",
                        "liquidity",
                    )
                },
                **early,
                "leg": x,
                "role": s["role"],
                "trigger": s["trigger"],
            }
        )
    for i, n in counts.items():
        require(
            sum(D(f["qty"]) * UNIT for f in facts[i]) == n,
            "execution quantity mismatch",
        )
    for j, c in enumerate(cycles):
        for i in dict.fromkeys(p["opened_by"] for p in c["curve"]):
            require(i in facts, "order spans cycles")
            c["fills"].extend(facts.pop(i))
        summarize(
            c,
            session["plan"]["assets"][c["asset"]],
            pos if j == len(cycles) - 1 else [0] * 3,
        )
    require(not facts, "unallocated fills")
    return dict(
        schema="fair_cross_pairs",
        start_us=e["start"],
        end_us=e["ended"],
        complete=e["complete"],
        flat_local=e["flat_local"],
        requires_query=e["requires_query"],
        counts={
            k: e["counts"][k]
            for k in ("place", "cancel", "amend", "errors", "pair_frames")
        },
        factors=NAMES,
        reasons=REASONS,
        signals=list(signals.values()),
        cycles=cycles,
    )


def save(data, output):
    output.mkdir(exist_ok=True, parents=True)
    (output / "pairs.json").write_text(
        json.dumps(data, allow_nan=False, ensure_ascii=False, separators=(",", ":"))
        + "\n"
    )
    for name, rows in [
        ("pairs", data["cycles"]),
        ("signals", data["signals"]),
        (
            "inventory",
            [
                dict(cycle=c["number"], symbol=c["symbol"], **p)
                for c in data["cycles"]
                for p in c["curve"]
            ],
        ),
    ]:
        with (output / (name + ".csv")).open("w", newline="") as stream:
            cols = [k for k in (rows[0] if rows else []) if k not in ("curve", "fills")]
            if name == "signals":
                # 首行可能来自冷启动或无模型的资产。后续事件首次出现的归因字段也必须进 CSV。
                cols.extend(sorted({k for r in rows for k in r if k not in cols}))
            if name == "signals" and any("execution" in r for r in rows):
                cols = [k for k in cols if k != "execution"] + ["execution"]
                rows = [dict(r, execution=json.dumps(r["execution"], separators=(",", ":"), allow_nan=False))
                        if "execution" in r else r for r in rows]
            writer = csv.DictWriter(stream, cols, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)


def settle(data, session, events, statement, proof):
    """独立的 USDT 变动和停机后成交。封口时的未决标记、库存与交易计数不回写。"""
    require(
        statement["run"] == session["run"] == proof["run"]
        and proof["kind"] == "verified_flat"
        and statement["before_us"] < data["start_us"]
        and statement["after_us"] > data["end_us"]
        and proof["started_us"] >= data["end_us"],
        "wrong settlement window",
    )
    rows = statement.get("fills", [])
    if rows:
        require(
            not data["complete"]
            and not data["flat_local"]
            and data["cycles"]
            and data["cycles"][-1]["status"] == "open"
            and data["end_us"] < statement["sent_us"] < proof["started_us"],
            "unexpected operator exit",
        )
        orders = {
            (r["intent"]["key"]["venue"], r["intent"]["key"]["order"])
            for r in events
            if r.get("event") == "intent"
            and r["intent"]["key"]["action"] == "place"
            and r["delivered"]
        }
        terminal = {
            (r["venue"], r["order"])
            for r in events
            if r.get("event") == "private" and r["terminal"] and not r.get("prior_flat")
        }
        require(
            orders == terminal and len(orders) == sum(data["counts"]["place"]),
            "unresolved orders at operator exit",
        )
        c = data["cycles"][-1]
        pos = c["curve"][-1]["base_atoms"].copy()
        # 同一毫秒的跨所成交没有可靠先后。合并成一条收尾库存点，逐笔价格和费用全部保留。
        for ms, group in groupby(
            sorted(rows, key=lambda f: f["time_ms"]), key=lambda f: f["time_ms"]
        ):
            require(
                statement["sent_us"]
                <= ms * 1000
                < min(statement["after_us"], proof["started_us"]),
                "operator execution outside snapshot",
            )
            for f in group:
                v, side = f["venue"], f["side"]
                size = D(f["qty"]) * UNIT
                require(
                    v in (0, 1, 2)
                    and side in (-1, 1)
                    and pos[v] * side < 0
                    and size == int(size)
                    and 0 < size <= abs(pos[v])
                    and f["symbol"] == c["symbol"]
                    and f["liquidity"] == "taker"
                    and D(f["price"]) > 0
                    and D(f["charge"]) >= 0
                    and D(f["rebate"]) == 0,
                    "invalid operator reduction",
                )
                pos[v] += side * int(size)
                c["fills"].append(
                    dict(
                        venue=v,
                        side=side,
                        qty=f["qty"],
                        price=f["price"],
                        charge=f["charge"],
                        rebate="0",
                        symbol=f["symbol"],
                        time_ms=ms,
                        liquidity="taker",
                        opened_by=None,
                        role="operator",
                        leg="emergency_reduce",
                        trigger="operator_exit",
                    )
                )
            c["curve"].append(
                dict(
                    seq=None,
                    at=ms * 1000,
                    base_atoms=pos.copy(),
                    net_atoms=sum(pos),
                    paired_atoms=min(
                        abs(pos[2]), sum(abs(x) for x in pos[:2] if x * pos[2] < 0)
                    ),
                    decision=None,
                    opened_by=None,
                    venue=None,
                    via_query=False,
                )
            )
        require(not any(pos), "operator exit incomplete")
        summarize(c, session["plan"]["assets"][c["asset"]], pos)
        c["status"] = "operator_exit"
        data["settled_us"] = c["end_us"]
    else:
        require(
            data["flat_local"] and not data["requires_query"],
            "unresolved strategy state",
        )
    changes = [D(x) for x in statement["delta_usdt"]]
    require(
        len(changes) == 3 and all(x.is_finite() for x in changes), "bad cash statement"
    )
    totals = [D(0)] * 3
    for c in data["cycles"]:
        for f in c["fills"]:
            totals[f["venue"]] += cash(f) + D(f["rebate"]) - D(f["charge"])
    # 只由 RX 自身逐笔合计和现金变化确认其返佣。分所差额留在账本，不跨所抵扣。
    no_funding = all(c["funding"] == "0" for c in data["cycles"])
    data["cash_gap"] = [str(a - b) for a, b in zip(changes, totals, strict=True)]
    data["cash_verified"] = changes == totals and no_funding
    if changes[2] == totals[2] and no_funding:
        for c in data["cycles"]:
            if D(c["pending_rx_rebate"]) > 0:
                net = D(c["gross"]) + D(c["rebate"]) - D(c["fee"])
                c.update(
                    net=str(net),
                    bp=float(net * 10000 / D(c["notional"])),
                    pending_rx_rebate="0",
                )
    data["flat_verified"] = True


def load_closed(directory):
    def read(name):
        return json.loads((directory / name).read_bytes())

    session = read("session.json")
    rows = [
        json.loads(s) for s in (directory / "trial.jsonl").read_bytes().splitlines()
    ]
    data = audit(session, rows, read("fills.json"))
    data["flat_verified"] = False
    proof = directory / "trial.after.json"
    if (directory / "settlement.json").is_file():
        settle(data, session, rows, read("settlement.json"), read("trial.after.json"))
        return data
    if proof.is_file():
        end = read("trial.after.json")
        data["flat_verified"] = (
            end["kind"] == "verified_flat"
            and end["run"] == session["run"]
            and end["started_us"] >= data["end_us"]
            and data["flat_local"]
            and not data["requires_query"]
        )
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--include",
        type=Path,
        action="append",
        default=[],
        help="已封口的独立运行目录。时间与决策号分开保留",
    )
    args = parser.parse_args()
    data = load_closed(args.directory)
    if args.include:
        history = [load_closed(p) for p in args.include]
        stop = data["start_us"]
        for item in sorted(history, key=lambda x: x["start_us"], reverse=True):
            require(
                item["flat_verified"]
                and item.get("settled_us", item["end_us"]) <= stop,
                "unverified or overlapping prior window",
            )
            stop = item["start_us"]
        data["history"] = history
    save(data, args.output)
    print(
        len(data["signals"]),
        "intents",
        len(data["cycles"]),
        "cycles",
        "flat verified",
        data["flat_verified"],
    )


if __name__ == "__main__":
    main()
