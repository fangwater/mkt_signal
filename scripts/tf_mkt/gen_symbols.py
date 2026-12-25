#!/usr/bin/env python3
"""Build the tf_mkt symbol table from live public contract lists.

A Binance USDT TradFi perpetual is the anchor. Another venue is linked only when
the venue itself flags the contract as a real-world asset AND its live price
agrees with Binance. Name equality alone is never enough.
"""
import argparse
import json
import os
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

URLS = {
    "bn_info": "https://fapi.binance.com/fapi/v1/exchangeInfo",
    "bn_px": "https://fapi.binance.com/fapi/v1/ticker/bookTicker",
    "sp_info": "https://api.binance.com/api/v3/exchangeInfo?permissions=SPOT",
    "sp_px": "https://api.binance.com/api/v3/ticker/bookTicker",
    "bg_info": "https://api.bitget.com/api/v2/mix/market/contracts?productType=usdt-futures",
    "bg_px": "https://api.bitget.com/api/v2/mix/market/tickers?productType=usdt-futures",
    "gt_info": "https://api.gateio.ws/api/v4/futures/usdt/contracts",
    "gt_px": "https://api.gateio.ws/api/v4/futures/usdt/tickers",
    "bb_info": "https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000",
    "bb_px": "https://api.bybit.com/v5/market/tickers?category=linear",
}
MAX_GAP = 0.03
# Same instrument listed under another name. Still subject to flag and price checks.
ALIASES = {"XAU": ["GOLD"], "XAG": ["SILVER"], "CL": ["USOIL", "WTI", "XTI"], "BZ": ["UKOIL", "BRENT", "XBR"],
           "NATGAS": ["NG", "XNG"], "COPPER": ["XCU", "HG"], "XPT": ["PLATINUM"], "XPD": ["PALLADIUM"]}
SPOT_FIXED = {"XAU": ["XAUTUSDT", "PAXGUSDT"]}


def fetch(item):
    name, url = item
    for attempt in range(3):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=20) as r:
                return name, json.load(r)
        except Exception as e:  # network or decode; retry then fail loudly
            err = e
            time.sleep(1 + attempt)
    raise SystemExit(f"{name}: {err}")


def mid(bid, ask, last=0):
    bid, ask, last = float(bid or 0), float(ask or 0), float(last or 0)
    return (bid + ask) / 2 if bid > 0 and ask > 0 else last


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--peers", required=True, help="asset -> [[peer, sign], ...]")
    ap.add_argument("--min-assets", type=int, default=150)
    args = ap.parse_args()
    with ThreadPoolExecutor(len(URLS)) as ex:
        d = dict(ex.map(fetch, URLS.items()))
    if d["bb_info"]["result"].get("nextPageCursor"):
        raise SystemExit("bybit contract list is paged; extend the fetch")

    bn_px = {x["symbol"]: mid(x["bidPrice"], x["askPrice"]) for x in d["bn_px"]}
    sp_px = {x["symbol"]: mid(x["bidPrice"], x["askPrice"]) for x in d["sp_px"]}
    spot_live = {x["symbol"] for x in d["sp_info"]["symbols"] if x["status"] == "TRADING"}
    bg_px = {x["symbol"]: mid(x["bidPr"], x["askPr"], x["lastPr"]) for x in d["bg_px"]["data"]}
    gt_px = {x["contract"]: mid(x["highest_bid"], x["lowest_ask"], x["last"]) for x in d["gt_px"]}
    bb_px = {x["symbol"]: mid(x["bid1Price"], x["ask1Price"], x["lastPrice"]) for x in d["bb_px"]["result"]["list"]}
    # base -> (native symbol, price, contract size in base units)
    venues = {
        "bitget": {x["baseCoin"]: (x["symbol"], bg_px.get(x["symbol"], 0), 1.0) for x in d["bg_info"]["data"]
                   if x["isRwa"] == "YES" and x["symbolStatus"] == "normal" and x["symbolType"] == "perpetual"},
        "gate": {x["name"][:-5]: (x["name"], gt_px.get(x["name"], 0), float(x["quanto_multiplier"])) for x in d["gt_info"]
                 if x["contract_type"] in ("stocks", "metals", "commodities", "indices", "forex")
                 and x["status"] == "trading" and not x["in_delisting"] and x["name"].endswith("_USDT")},
        "bybit": {x["baseCoin"]: (x["symbol"], bb_px.get(x["symbol"], 0), 1.0) for x in d["bb_info"]["result"]["list"]
                  if x["symbolType"] in ("stock", "ETF", "commodity", "forex") and x["status"] == "Trading"
                  and x["quoteCoin"] == "USDT" and x["contractType"] == "LinearPerpetual"},
    }

    assets, rejected, skipped = [], [], []
    for s in sorted(d["bn_info"]["symbols"], key=lambda s: s["symbol"]):
        if s["contractType"] != "TRADIFI_PERPETUAL":
            continue
        base, kind = s["baseAsset"], s["underlyingType"]
        if s["status"] != "TRADING" or s["quoteAsset"] != "USDT" or kind == "PREMARKET":
            skipped.append([s["symbol"], s["status"], s["quoteAsset"], kind])
            continue
        px = bn_px.get(s["symbol"], 0)
        if px <= 0:
            skipped.append([s["symbol"], "no price", s["quoteAsset"], kind])
            continue
        row = {"asset": base, "kind": kind, "bn": s["symbol"]}
        for v, table in venues.items():
            for name in [base, *ALIASES.get(base, [])]:
                if name in table:
                    native, p, size = table[name]
                    if p > 0 and abs(p / px - 1) <= MAX_GAP:
                        row[v], row[v + "_size"] = native, size
                        break
                    rejected.append([base, v, native, px, p])
        spot = []
        for sym in SPOT_FIXED.get(base, [base + "BUSDT"]):
            if sym in spot_live:
                p = sp_px.get(sym, 0)
                if p > 0 and abs(p / px - 1) <= MAX_GAP:
                    spot.append(sym)
                else:
                    rejected.append([base, "spot", sym, px, p])
        row["spot"] = spot
        assets.append(row)
    live = {a["asset"] for a in assets}
    peers = json.load(open(args.peers))
    for a in assets:
        a["peers"] = [p for p in peers.get(a["asset"], []) if p[0] in live]
    if len(assets) < args.min_assets:
        raise SystemExit(f"only {len(assets)} assets; refusing to replace the table")
    out = {"generated_ms": int(time.time() * 1000), "assets": assets, "rejected": rejected, "skipped": skipped}
    tmp = args.out + ".tmp"
    with open(tmp, "w") as f:
        json.dump(out, f, indent=1)
    os.replace(tmp, args.out)
    n = lambda k: sum(1 for a in assets if a.get(k))
    print(f"assets={len(assets)} bitget={n('bitget')} gate={n('gate')} bybit={n('bybit')} spot={n('spot')} "
          f"any_venue={sum(1 for a in assets if any(a.get(v) for v in venues))} peers={n('peers')} "
          f"rejected={len(rejected)} skipped={len(skipped)}", file=sys.stderr)


if __name__ == "__main__":
    main()
