#!/usr/bin/env python3
"""Ticker list of mkt_us_sip: US stocks with a Binance perpetual, verified by price.

A ticker is accepted only when its hourly SIP closes agree with the Binance
perpetual at the same hours; an equal name is never enough. Works at any time of
day because history is compared, not the current price.
Needs APCA_API_KEY_ID / APCA_API_SECRET_KEY in the environment.
"""
import argparse
import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

DAYS = 10
MIN_HOURS = 8
MAX_GAP = 0.02
HOUR = 3600
ALIASES = {"BRKB": "BRK.B", "BRKA": "BRK.A", "BFB": "BF.B"}


def get(url, headers=None):
    for attempt in range(4):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", **(headers or {})})
            with urllib.request.urlopen(req, timeout=20) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code in (400, 401, 403, 404, 422):
                raise
            err = e
        except Exception as e:
            err = e
        time.sleep(1 + 2 * attempt)
    raise err


def us_closes(tickers, start):
    """ticker -> {hour start: close}; an unknown ticker is simply absent."""
    head = {"APCA-API-KEY-ID": os.environ["APCA_API_KEY_ID"].strip(),
            "APCA-API-SECRET-KEY": os.environ["APCA_API_SECRET_KEY"].strip()}
    query = {"symbols": ",".join(tickers), "timeframe": "1Hour", "feed": "sip", "limit": 10000,
             "start": datetime.fromtimestamp(start, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    out = {}
    while True:
        try:
            page = get("https://data.alpaca.markets/v2/stocks/bars?" + urllib.parse.urlencode(query), head)
        except urllib.error.HTTPError as e:
            if e.code == 400 and len(tickers) > 1:  # one malformed ticker rejects the whole batch
                half = len(tickers) // 2
                return {**us_closes(tickers[:half], start), **us_closes(tickers[half:], start)}
            if e.code == 400:
                return {}
            raise SystemExit(f"Alpaca HTTP {e.code} {e.reason}")
        for ticker, bars in (page.get("bars") or {}).items():
            for b in bars:
                t = datetime.fromisoformat(b["t"].replace("Z", "+00:00")).timestamp()
                out.setdefault(ticker, {})[int(t)] = float(b["c"])
        if not page.get("next_page_token"):
            return out
        query["page_token"] = page["next_page_token"]


def bn_closes(symbol):
    rows = get(f"https://fapi.binance.com/fapi/v1/klines?symbol={symbol}&interval=1h&limit={DAYS * 24}")
    return {r[0] // 1000: float(r[4]) for r in rows}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols", required=True, help="table written by scripts/tf_mkt/gen_symbols.py")
    ap.add_argument("--out", required=True)
    ap.add_argument("--min-assets", type=int, default=150)
    args = ap.parse_args()
    assets = [a for a in json.load(open(args.symbols))["assets"] if a["kind"] == "EQUITY"]
    tickers = {a["asset"]: ALIASES.get(a["asset"], a["asset"]) for a in assets}
    start = int(time.time()) - DAYS * 24 * HOUR
    names = sorted(tickers.values())
    with ThreadPoolExecutor(6) as ex:
        us = {}
        for part in ex.map(lambda i: us_closes(names[i:i + 50], start), range(0, len(names), 50)):
            us.update(part)
        bn = dict(zip((a["asset"] for a in assets), ex.map(lambda a: bn_closes(a["bn"]), assets)))

    now = int(time.time()) // HOUR * HOUR  # the running hour has no close yet
    accepted, rejected = {}, []
    for asset, ticker in tickers.items():
        a, b = us.get(ticker, {}), bn[asset]
        ratios = [a[t] / b[t] for t in a if t in b and t < now and b[t] > 0]
        if len(ratios) < MIN_HOURS:
            rejected.append([asset, ticker, f"{len(ratios)} common hours"])
        elif abs(statistics.median(ratios) - 1) > MAX_GAP:
            rejected.append([asset, ticker, f"median price ratio {statistics.median(ratios):.4f}"])
        else:
            accepted[asset] = ticker
    print(f"us tickers={len(accepted)} of {len(assets)} rejected={rejected}", file=sys.stderr)
    if len(accepted) < args.min_assets:
        raise SystemExit(f"only {len(accepted)} tickers; refusing to replace the map")
    with open(args.out + ".tmp", "w") as f:
        json.dump(accepted, f, indent=0, sort_keys=True)
    os.replace(args.out + ".tmp", args.out)


if __name__ == "__main__":
    main()
