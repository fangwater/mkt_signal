#!/usr/bin/env python3
"""Shows or changes the tickers of mkt_us_sip in Redis (on the host that runs it).

  symbols.py show | json
  symbols.py add XLF BRK.B      each must have traded in the last 10 days
  symbols.py remove XLF
  symbols.py candidates         Binance-listed stocks that are not in the list yet

Run through scripts/symbols.sh, which loads env.sh and the key.
"""
import json
import os
import subprocess
import sys
import tempfile
import time

from gen_symbols import DAYS, us_closes

KEY = os.environ["MKT_US_SIP_REDIS_KEY"]


def redis(*args):
    r = subprocess.run(["redis-cli", "--raw", *args], capture_output=True, text=True)
    out = r.stdout.strip()
    if r.returncode or out.startswith(("ERR", "NOPERM", "WRONGTYPE", "MISCONF", "NOAUTH")):
        raise SystemExit(f"redis {args[0]}: {out} {r.stderr.strip()}")
    return out.split()


def main():
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    action, tickers = sys.argv[1], sys.argv[2:]
    now = set(redis("SMEMBERS", KEY))
    if action == "show":
        print(len(now), *sorted(now))
    elif action == "json":
        if not now:
            raise SystemExit(f"{KEY} is empty")
        print(json.dumps({t: t for t in sorted(now)}, indent=0))
    elif action == "add" and tickers:
        traded = us_closes(tickers, int(time.time()) - DAYS * 86400)
        bad = [t for t in tickers if not traded.get(t)]
        if bad:
            raise SystemExit(f"no trades at Alpaca, nothing changed: {bad}")
        print("added", *redis("SADD", KEY, *tickers))
    elif action == "remove" and tickers:
        if unknown := [t for t in tickers if t not in now]:
            raise SystemExit(f"not in the list, nothing changed: {unknown}")
        if not now - set(tickers):
            raise SystemExit("refusing to empty the list")
        print("removed", *redis("SREM", KEY, *tickers))
    elif action == "candidates":
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "us.json")
            script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "gen_symbols.py")
            subprocess.run([sys.executable, script, "--symbols", os.environ["MKT_US_SIP_ASSETS"],
                            "--out", out], check=True)
            print(*sorted(set(json.load(open(out)).values()) - now))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
