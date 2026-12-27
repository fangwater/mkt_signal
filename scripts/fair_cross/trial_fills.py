"""封口后用签名 GET 取成交事实。只按本次归属输出脱敏的决策序号，绝不读取未结束的窗口。"""

import argparse
import json
import os
import runpy
from decimal import Decimal as D
from pathlib import Path


def check(ok, why):
    if not ok:
        raise ValueError(why)


def read_fills(folder, api):
    journal = [json.loads(x) for x in (folder / "trial.jsonl").read_text().splitlines()]
    plan = json.loads((folder / "session.json").read_bytes())
    end = journal[-1]
    check(
        end.get("mode") == "trial"
        and plan["run"] == end["run"]
        and end["trading"]
        and end["start"] > 0,
        "unsealed trial",
    )
    lo = end["start"] // 1000 - 2000
    hi = end["ended"] // 1000 + 2000
    orders = {}
    exchange = {}
    for r in journal:
        if r.get("event") == "intent" and r["delivered"]:
            k = r["intent"]["key"]
            check(k["run"] == end["run"] and k["source"] == 3, "bad source")
            if k["action"] == "place":
                orders[k["venue"], str(k["order"])] = k
        elif (
            r.get("event") == "private"
            and r.get("exchange_order")
            and not r.get("prior_flat")
        ):
            exchange[r["venue"], str(r["exchange_order"])] = str(r["order"])

    def get(v, path, kw):
        api["ENDPOINTS"]["fills"] = (v, path, kw)
        return api["get"]("fills")

    out = []
    seen = set()

    def push(
        v, client, code, trade, side, symbol, qty, price, charge, rebate, role, ms
    ):
        key = (v, str(client))
        if key not in orders and client in ("", None):
            key = (v, exchange.get((v, str(code))))
        check(key in orders, "unowned fill in dedicated account")
        k = orders[key]
        a = plan["plan"]["assets"][k["asset"]]
        expected = plan["mapping"][k["asset"]]["asset"]
        if v == 0:
            expected += "USDT"
        if v == 1:
            expected = {"COPPER": "XCU", "NATGAS": "NG"}.get(
                expected, expected
            ) + "_USDT"
        if v == 2:
            expected = "BINANCE_PERP_" + expected + "_USDT"
        check(
            side == k["side"]
            and symbol == expected
            and lo <= ms <= hi
            and (v, trade) not in seen
            and trade,
            "conflicting execution",
        )
        check(
            exchange.get((v, str(code)), str(client)) == str(key[1]),
            "order identity conflict",
        )
        seen.add((v, trade))
        spec = a["contracts"][v]
        size = abs(D(str(qty))) * a["base_atoms_per_lot"] / spec["native_atoms_per_lot"]
        check(
            size > 0 and D(str(price)) > 0 and charge >= 0 and rebate >= 0,
            "invalid trade",
        )
        out.append(
            dict(
                opened_by=k["decision"],
                venue=v,
                symbol=a["symbol"],
                time_ms=ms,
                side=side,
                qty=str(size),
                price=str(price),
                charge=str(charge),
                rebate=str(rebate),
                liquidity=role.lower() if role else None,
            )
        )

    if any(v == 0 for v, _ in orders):
        data = get(
            "bg",
            "/api/v3/trade/fills",
            {
                "category": "USDT-FUTURES",
                "startTime": str(lo),
                "endTime": str(hi),
                "limit": "100",
            },
        )
        rows = data["list"] or []
        check(len(rows) < 100, "Bitget pagination required")
        for r in rows:
            check(
                r["category"] == "USDT-FUTURES"
                and r["feeDetail"]
                and all(x["feeCoin"] == "USDT" for x in r["feeDetail"]),
                "Bitget fee currency",
            )
            fee = sum(D(x["fee"]) for x in r["feeDetail"])
            push(
                0,
                r["clientOid"],
                r.get("orderId"),
                r["execId"],
                {"buy": 1, "sell": -1}[r["side"]],
                r["symbol"],
                r["execQty"],
                r["execPrice"],
                max(0, fee),
                max(0, -fee),
                r["tradeScope"],
                int(r["createdTime"]),
            )
    if any(v == 1 for v, _ in orders):
        rows = get(
            "gate",
            "/api/v4/futures/usdt/my_trades",
            {"limit": "100"},
        )

        # Gate 最近成交接口不按 from/to 筛选。用实际成交时间过滤，并核对是否覆盖整个窗口。
        def traded_ms(r):
            return int(
                D(str(r.get("create_time_ms") or D(str(r["create_time"])) * 1000))
            )

        check(
            len(rows) < 100 or min(map(traded_ms, rows)) < lo,
            "Gate pagination required",
        )
        rows = [r for r in rows if lo <= traded_ms(r) <= hi]
        for r in rows:
            qty = D(str(r["size"]))
            fee = D(str(r["fee"]))
            check(
                r["role"] in ("maker", "taker") and D(str(r.get("point_fee", 0))) == 0,
                "unknown Gate fee or role",
            )
            ms = traded_ms(r)
            push(
                1,
                str(r.get("text", "")).removeprefix("t-"),
                r["order_id"],
                r["id"],
                1 if qty > 0 else -1,
                r["contract"],
                qty,
                r["price"],
                max(0, fee),
                max(0, -fee),
                r["role"],
                ms,
            )
    if any(v == 2 for v, _ in orders):
        page = get(
            "rx",
            "/api/v1/trading/executions/pageable",
            {
                "begin": str(lo),
                "end": str(hi),
                "exchange": "BINANCE",
                "page": "1",
                "pageSize": "1000",
            },
        )
        rows = page["list"]
        check(
            page["page"] == 1
            and page["pageNum"] <= 1
            and page["totalSize"] == len(rows),
            "RX pagination required",
        )
        for r in rows:
            check(
                r["exchangeType"] == "BINANCE"
                and str(r["portfolioId"]) == os.environ["LTP_PORTFOLIO_ID"]
                and r["businessType"] == "PERP",
                "RX scope",
            )
            fee, rebate = D(r["fee"]), D(r["rebate"])
            check(
                (not fee or r["feeCoin"] == "USDT")
                and (not rebate or r["rebateCoin"] == "USDT"),
                "RX fee currency",
            )
            push(
                2,
                r["clientOrderId"],
                r["orderId"],
                r["transactionId"],
                {"BUY": 1, "SELL": -1}[r["side"]],
                r["sym"],
                r["quantity"],
                r["price"],
                fee,
                rebate,
                r.get("execType"),
                int(r["createAt"]),
            )
    return sorted(out, key=lambda x: (x["time_ms"], x["opened_by"]))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder", type=Path)
    p.add_argument("--read-account", action="store_true")
    args = p.parse_args()
    if not args.read_account:
        print("dry-run, no network requests")
    else:
        print(
            json.dumps(
                read_fills(args.folder, runpy.run_path(str(args.folder / "read.py"))),
                allow_nan=False,
            )
        )
