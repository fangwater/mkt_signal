"""将四所 L1 合约表压缩成只含可验证同市场路由的盘前名册。"""
import argparse
import csv
import json
from pathlib import Path

TABLE = Path(__file__).resolve().parents[2] / "crates/fair_cross/listings.json"
MARKETS = {"US": "EQUITY", "HK": "HK_EQUITY", "CN": "CN_EQUITY", "KR": "KR_EQUITY",
           "TW": "TW_EQUITY", "COMMODITY": "COMMODITY", "FX": "FX"}
VENUES = ("bn", "bitget", "gate", "bybit")


def compile_rows(rows, copper=None):
    by_asset = {}
    seen = set()
    for r in rows:
        a, i = r["asset"], int(r["v"])
        if not 0 <= i < 4 or (i, r["symbol"]) in seen or i in by_asset.get(a, {}):
            raise ValueError(f"ambiguous listing {a} {i}")
        seen.add((i, r["symbol"]))
        by_asset.setdefault(a, {})[i] = r
    out = {}
    for a, legs in sorted(by_asset.items()):
        home = legs.get(0, {})
        if home.get("listing") not in MARKETS or home.get("identity") != "reference":
            continue
        if home["symbol"] != a + "USDT" or float(home["mult"]) != 1:
            raise ValueError(f"unexpected reference {a}")
        row = {"kind": MARKETS[home["listing"]], "bn": home["symbol"]}
        for i in (1, 2, 3):
            leg = legs.get(i, {})
            if leg.get("listing") not in ("same", "binance_index"):
                continue
            if leg.get("identity") not in ("price", "name_only") or not leg.get("mult"):
                continue
            mult = float(leg["mult"])
            if not 0 < mult < float("inf") or (i != 2 and mult != 1):
                raise ValueError(f"unsupported multiplier {a} {i}")
            row[VENUES[i]] = leg["symbol"]
            if i == 2:
                row["gate_size"] = mult
        out[a] = row
    # 历史库缺少 Bybit 的铜别名。只承认明确引用该 Binance 指数且乘数一致的官方成分。
    if copper is not None:
        idx = copper["result"]
        if (copper["retCode"] != 0 or idx["indexName"] != "XCUUSDT"
                or out["COPPER"]["kind"] != "COMMODITY"
                or "bybit" in out["COPPER"]
                or not any(c["exchange"] == "Binance_Index" and c["spotPair"].upper() == "COPPERUSDT"
                           and float(c["weight"]) > 0 and float(c["multiplier"]) == 1
                           for c in idx["components"])):
            raise ValueError("unverified XCUUSDT index")
        out["COPPER"]["bybit"] = "XCUUSDT"
    return out


def approved(asset, listings, venue):
    row = listings.get(asset["asset"])
    if not row or row["bn"] != asset["bn"] or row["kind"] != asset.get("kind"):
        return False
    return bool(row.get(venue) and row[venue] == asset.get(venue)
                and asset.get(venue + "_size", 1) == row.get(venue + "_size", 1))


def screen(symbols, fees):
    """只改变会话路由。保留完整 IPC 订阅表和原始 asset 序号。"""
    table = json.loads(TABLE.read_bytes())
    by_symbol = dict(fees["by_symbol"])
    for a in symbols["assets"]:
        bn = a["bn"]
        if bn not in by_symbol:
            continue
        # 盘前规格引用 Gate mark、数量单位与风控上限，不能借用不匹配市场的参数。
        if not approved(a, table, "gate"):
            print("exclude", bn, "unverified Gate listing or market")
            del by_symbol[bn]
        elif "bitget" in by_symbol[bn] and not approved(a, table, "bitget"):
            print("exclude Bitget", bn, "unverified listing or market")
            by_symbol[bn] = {k: v for k, v in by_symbol[bn].items() if k != "bitget"}
    return {**fees, "by_symbol": by_symbol}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("contracts", type=Path)
    parser.add_argument("--bybit-copper", type=Path)
    parser.add_argument("--output", type=Path, default=TABLE)
    args = parser.parse_args()
    with args.contracts.open() as src:
        results = compile_rows(csv.DictReader(src), json.loads(args.bybit_copper.read_bytes())
                               if args.bybit_copper else None)
    args.output.write_text("{\n" + ",\n".join(
        f'  {json.dumps(key)}: {json.dumps(row)}' for key, row in results.items()) + "\n}\n")
    print(len(results), "reference listings")
