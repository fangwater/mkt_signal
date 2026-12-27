#!/usr/bin/env python3
"""Serve sealed, prevalidated offline ledgers from memory. No DB or account access."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from analysis_data import export, journal, require

WEB = Path(__file__).resolve().parents[2]/"web"/"fair_cross"
PAGE = 20
COLUMNS = {"id", "order", "symbol", "venue", "other", "other_order", "role", "decision", "side",
           "action", "price", "status", "trade", "base", "reason", "net", "base_qty", "cancel"}


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, default=str, separators=(",", ":")).encode()


class Ledger:
    def __init__(self, data):
        self.tables = data.pop("rows")
        self.detail = {}
        self.counts = {}
        self.summary = {}
        self.links = {}
        venues, symbols = set(), set()
        for tab, rows in self.tables.items():
            self.counts[tab] = len(rows)
            self.summary[tab] = []
            for i, row in enumerate(rows):
                row["id"] = i
                venues.add(row["venue"])
                symbols.add(row["symbol"])
                self.summary[tab].append({k: v for k, v in row.items() if k in COLUMNS})
                if tab == "orders":
                    require(i + 1 == row["decision"], "non-contiguous decision index")
                if tab in ("pairs", "fills"):
                    refs = (("open_decision", "close_decision", "open_cancel", "close_cancel")
                            if tab == "pairs" else ("decision", "cancel"))
                    if self.tables["orders"]:
                        for d in {row.get(k) for k in refs} - {None}:
                            self.links.setdefault(d, []).append(dict(tab=tab, id=i))
        self.meta = dict(**data, counts=self.counts, symbols=sorted(symbols), venues=sorted(venues))
        for tab, rows in self.tables.items():
            for row in rows:
                if tab == "orders":
                    row["links"] = self.links.get(row["decision"], [])
                self.detail[tab, row["id"]] = encode(row)
        del self.tables, self.links

    def query(self, q):
        tab = q["tab"]
        if "id" in q:
            return self.detail[tab, int(q["id"])]
        page = int(q.get("page", "1"))
        require(1 <= page <= 10**8, "bad page")
        action, symbol, venue, order = (q.get(f, "") for f in ("action", "symbol", "venue", "order"))
        records = self.summary[tab]
        if action or symbol or venue or order:
            records = [r for r in records if (not action or r.get("action") == action)
                       and (not symbol or r["symbol"] == symbol)
                       and (not venue or venue in (r["venue"], r.get("other")))
                       and (not order or order in (r["order"], r.get("other_order")))]
        return encode(dict(total=len(records), page=page, size=PAGE, rows=records[(page-1)*PAGE:page*PAGE]))


def server(ledgers, port, pairs=None):
    require((ledgers or pairs) and len({v.meta["label"] for v in ledgers}) == len(ledgers), "missing or repeated run")
    assets = {"/": ("text/html", (WEB/"analysis.html").read_bytes()),
              "/style.css": ("text/css", (WEB/"style.css").read_bytes()),
              "/analysis.js": ("text/javascript", (WEB/"analysis.js").read_bytes()),
              "/healthz": ("application/json", encode({"status": "ok", "ledgers": len(ledgers)})),
              "/api/runs": ("application/json", encode([v.meta for v in ledgers]))}

    for ext, mime in [("html", "text/html"), ("css", "text/css"), ("js", "text/javascript")]:
        name = "pairs." + ext
        assets["/" + name] = (mime, (WEB / name).read_bytes())
    if pairs:
        data = json.loads(pairs.read_bytes())
        require(data.get("schema") == "fair_cross_pairs" and isinstance(data["cycles"], list),
                "expected a redacted pair_ledger export")
        assets["/pairs.json"] = ("application/json", encode(data))
        if not ledgers:
            assets["/"] = assets["/pairs.html"]

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            try:
                url = urlsplit(self.path)
                if self.headers.get("Host", "").split(":")[0] not in ("localhost", "127.0.0.1"):
                    return self.send_error(403)
                if url.path == "/api/rows":
                    q = {k: v[0] for k, v in parse_qs(url.query, max_num_fields=10).items()}
                    index = int(q["run"])
                    require(0 <= index < len(ledgers), "unknown run")
                    data = ledgers[index].query(q)
                    kind = "application/json"
                elif url.path in assets:
                    kind, data = assets[url.path]
                else:
                    return self.send_error(404)
            except (ValueError, KeyError, IndexError):
                return self.send_error(400, "Invalid ledger query")
            self.send_response(200)
            self.send_header("Content-Type", kind+"; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; object-src 'none'")
            self.end_headers()
            try:
                self.wfile.write(data)
            except (ConnectionError, TimeoutError):
                pass

        def log_message(self, format, *args):
            # Don't persist order searches, keys or query strings to a server log.
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--journal", type=Path, action="append", default=[])
    parser.add_argument("--export", type=Path, action="append", default=[])
    parser.add_argument("--pairs", type=Path, help="pair_ledger.py 脱敏导出的 pairs.json")
    parser.add_argument("--port", type=int, default=18742)
    args = parser.parse_args()
    if not args.journal and not args.export and not args.pairs:
        parser.error("give --journal, --export or --pairs")
    ledgers = [Ledger(journal(p)) for p in args.journal]
    ledgers.extend(Ledger(export(p, f"Export {i+1}")) for i, p in enumerate(args.export))
    with server(ledgers, args.port, args.pairs) as httpd:
        print(f"fair_cross analysis  http://127.0.0.1:{httpd.server_port}  ({len(ledgers)} ledgers)", flush=True)
        httpd.serve_forever()


if __name__ == "__main__":
    main()
