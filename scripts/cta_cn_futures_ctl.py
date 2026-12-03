#!/usr/bin/env python3
"""Operate a cta-cn_futures instance (cn-futures-01 by default) through its HTTP API.

Every write goes to the worker's control API; nothing here edits files.
Commands that move positions ask for confirmation unless -y is given;
--dry-run validates without changing anything.

  list                                  products, roster state, product positions
  show SYMBOL                           one product's frequencies and combination
  status [SYMBOL]                       live state: phase, product position, published targets
  roster SYMBOL...                      trade exactly these products: every other one goes off and to 0
  flatten SYMBOL...                     take products off the roster: every position goes to 0
  online SYMBOL...                      put products back on the roster (starts flat, then decides)
  factors SYMBOL FREQ --rules FILE      replace one frequency's factor rules (and settings)
  factors SYMBOL FREQ --remove          remove a frequency (its position goes to 0)
  aggregate SYMBOL [--algorithm v3|per_frequency] [--lots N|auto] [--open-long X ...]
  recompute [SYMBOL...] [--freq F ...]  re-decide the newest closed bar now
  add SYMBOL [FREQ --rules FILE]        create a product new to the instance (off the roster)
  config get [FILE]                     the whole configuration (the form `config put` takes)
  config put FILE                       overwrite the whole configuration
  manager [--sync]                      Manager binding status, or bind now

Rules FILE (or - for stdin) is a JSON array, e.g.
  [{"factor":"baseline_075","sign":1,"NQ":"0.20/0.80"},
   {"factor":"baseline_075","sign":1,"NQ":"0.50/0.50","id":"baseline_075_breakout"}]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

DEFAULT_URL = "http://127.0.0.1:19401"
DEFAULT_TOKEN = Path.home() / "cta-cn_futures-01" / "data" / "config-access-token"
FREQUENCIES = ("1h", "1min", "5min", "15min")
RESULTS = {
    "recomputed": "已重算",
    "zeroed": "已按 0 清仓",
    "warming": "预热中",
    "disabled": "未交易",
    "unchanged": "未变化",
}


class ApiError(Exception):
    def __init__(self, status: int, body):
        super().__init__(status)
        self.status = status
        self.body = body


class Client:
    def __init__(self, url: str, token_file: Path):
        self.url = url.rstrip("/")
        self.token_file = token_file

    def _token(self) -> str:
        try:
            return self.token_file.read_text().strip()
        except OSError as error:
            sys.exit(f"cannot read access token {self.token_file}: {error}")

    def call(self, method: str, path: str, body=None):
        headers = {"Content-Type": "application/json"}
        if method != "GET":
            headers["Authorization"] = "Bearer " + self._token()
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(self.url + path, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=180) as response:
                raw = response.read()
        except urllib.error.HTTPError as error:
            raw = error.read()
            try:
                parsed = json.loads(raw or b"null")
            except ValueError:
                parsed = raw.decode(errors="replace")
            raise ApiError(error.code, parsed) from None
        except urllib.error.URLError as error:
            sys.exit(f"cannot reach {self.url}: {error.reason}")
        return json.loads(raw or b"null")

    def get(self, path: str):
        return self.call("GET", path)

    def post(self, path: str, body=None):
        return self.call("POST", path, {} if body is None else body)


def report_error(error: ApiError) -> int:
    body = error.body
    print(f"失败（HTTP {error.status}）", file=sys.stderr)
    if not isinstance(body, dict):
        print(body, file=sys.stderr)
        return 1
    if body.get("error"):
        print("  " + str(body["error"]), file=sys.stderr)
    for violation in body.get("violations") or []:
        where = violation.get("product", "")
        if violation.get("frequency"):
            where += " " + violation["frequency"]
        print(f"  - {where}: {violation.get('reason')}", file=sys.stderr)
    if body.get("detail"):
        print("  原因: " + str(body["detail"]), file=sys.stderr)
    if body.get("hint"):
        print("  提示: " + str(body["hint"]), file=sys.stderr)
    if body.get("expected"):
        print("  正确示例:", file=sys.stderr)
        print(json.dumps(body["expected"], ensure_ascii=False, indent=2), file=sys.stderr)
    return 1


def targets_text(targets) -> str:
    return ", ".join(f"{contract}={lots}" for contract, lots in (targets or {}).items()) or "无"


def outcome_text(outcome) -> str:
    if isinstance(outcome, dict):
        return "错误: " + str(outcome.get("error", outcome))
    return RESULTS.get(outcome, str(outcome))


def print_products(reply, raw: bool, only=None) -> int:
    """Prints the products acted on (others only when they failed)."""
    if raw:
        print(json.dumps(reply, ensure_ascii=False, indent=2))
    failed = False
    for symbol, row in sorted((reply or {}).get("products", {}).items()):
        if raw:
            failed |= "error" in row
            continue
        if "error" in row:
            failed = True
            print(f"{symbol}: 失败 - {row['error']}")
            continue
        if only is not None and symbol not in only:
            continue
        if row.get("created"):
            print(f"{symbol}: 已创建（{'在线' if row.get('enabled') else '下线'}），{row.get('state', '')}")
            continue
        state = "在线" if row.get("enabled") else "下线"
        summary = row.get("summary")
        line = f"{symbol}: {state}"
        if summary:
            line += f"，品种仓位 {summary['target_lots']} 手（{summary.get('contract') or '-'}，v3 {summary['lots']} 手/方向）"
        print(line)
        for frequency in FREQUENCIES:
            info = (row.get("frequencies") or {}).get(frequency)
            if not info:
                continue
            note = "（仅参考）" if summary else ""
            print(
                f"    {frequency:>5}: {outcome_text(info.get('result'))}，"
                f"{'交易中' if info.get('trading') else '未交易'}，本频段目标{note} {targets_text(info.get('target'))}"
            )
    manager = (reply or {}).get("manager")
    if manager and not raw:
        line = f"Manager 绑定: {manager.get('state')}"
        if manager.get("added"):
            line += f"，新增 {json.dumps(manager['added'], ensure_ascii=False)}"
        if manager.get("retired"):
            line += f"，清理 {json.dumps(manager['retired'], ensure_ascii=False)}"
        if manager.get("error"):
            line += f"，错误 {manager['error']}"
        print(line)
    return 1 if failed else 0


def confirm(question: str, yes: bool) -> None:
    if yes:
        return
    if not sys.stdin.isatty():
        sys.exit(question + "（非交互模式请加 -y）")
    if input(question + " [y/N] ").strip().lower() not in ("y", "yes"):
        sys.exit("已取消")


def load_json(path: str):
    text = sys.stdin.read() if path == "-" else Path(path).read_text()
    try:
        return json.loads(text)
    except ValueError as error:
        sys.exit(f"{path} 不是合法 JSON: {error}")


def symbols(values) -> list[str]:
    return [value.strip().upper() for value in values]


def cmd_list(client: Client, args) -> int:
    index = client.get("/api/products")
    state = client.get("/state")
    reports = {state.get("symbol"): state, **(state.get("products") or {})}
    if args.json:
        print(json.dumps({"products": index["products"], "state": state}, ensure_ascii=False, indent=2))
        return 0
    print(f"{index['name']}  共 {len(index['products'])} 个品种")
    for product in index["products"]:
        report = reports.get(product["symbol"]) or {}
        summary = report.get("summary") or {}
        position = f"{summary['target_lots']:+d} 手 {summary.get('contract') or ''}" if summary else "按频段"
        print(
            f"  {product['symbol']:<3} {product['exchange']:<5} {'在线' if product['enabled'] else '下线'}  "
            f"{report.get('phase', '-'):<12} {position}"
        )
    return 0


def cmd_show(client: Client, args) -> int:
    detail = client.get(f"/api/products/{args.symbol.upper()}")
    if args.json:
        print(json.dumps(detail, ensure_ascii=False, indent=2))
        return 0
    aggregate = detail.get("aggregate") or {}
    print(f"{detail['symbol']} {detail['exchange']}  {'在线' if detail['enabled'] else '下线'}  组 {detail['strategy_group']}")
    print(
        f"  品种合成: {aggregate.get('algorithm', 'v3')}，手数 {detail['product_lots']}"
        f"{'' if aggregate.get('lots') else '（自动）'}，阈值 {json.dumps(aggregate.get('combination') or 'default')}"
    )
    for frequency in FREQUENCIES:
        spec = detail["frequencies"][frequency]
        configured = frequency in detail["configured"]
        if not configured:
            print(f"  {frequency:>5}: 未配置")
            continue
        print(
            f"  {frequency:>5}: {'启用' if spec['enabled'] else '关闭'}，{spec['position_algorithm']}，"
            f"{len(spec['rules'])} 条规则"
        )
        for rule in spec["rules"]:
            print(f"         {json.dumps(rule, ensure_ascii=False)}")
    return 0


def cmd_status(client: Client, args) -> int:
    path = f"/products/{args.symbol.lower()}/state" if args.symbol else "/state"
    state = client.get(path)
    if args.json:
        print(json.dumps(state, ensure_ascii=False, indent=2))
        return 0
    reports = [state] if args.symbol else [state, *(state.get("products") or {}).values()]
    for report in reports:
        summary = report.get("summary") or {}
        publication = report.get("manager_publication") or {}
        print(
            f"{report.get('symbol')}: {report.get('phase')}，live={report.get('live_ready')}"
            + (f"，品种仓位 {summary.get('target_lots')} 手 {summary.get('contract')}" if summary else "")
            + (f"，错误 {report['error']}" if report.get("error") else "")
        )
        for member, position in (report.get("strategies") or {}).items():
            print(f"    推送 {member}: {targets_text(position.get('targets'))}")
        if publication.get("error"):
            print(f"    Manager 推送: {publication['error']}")
    return 0


def cmd_switch(client: Client, args, enabled: bool) -> int:
    products = symbols(args.symbols)
    if not args.dry_run:
        action = "上线（从空仓开始，按当前信号建仓）" if enabled else "下线并按 0 平掉全部持仓"
        confirm(f"{', '.join(products)}: {action}，确认？", args.yes)
    reply = client.post(
        "/api/products/switch",
        {"products": {symbol: enabled for symbol in products}, "recompute": not args.no_recompute,
         "dry_run": args.dry_run},
    )
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    return print_products(reply, args.json, set(products))


def cmd_roster(client: Client, args) -> int:
    wanted = set(symbols(args.symbols))
    products = {row["symbol"]: row["enabled"] for row in client.get("/api/products")["products"]}
    unknown = sorted(wanted - set(products))
    if unknown:
        print(f"本实例没有这些品种: {', '.join(unknown)}（先用 `add` 创建）", file=sys.stderr)
        return 1
    turn_on = sorted(symbol for symbol in wanted if not products[symbol])
    turn_off = sorted(symbol for symbol, on in products.items() if on and symbol not in wanted)
    keep = sorted(symbol for symbol in wanted if products[symbol])
    print(f"交易列表 {len(wanted)} 个: {', '.join(sorted(wanted))}")
    print(f"  保持在线 {len(keep)} 个: {', '.join(keep) or '无'}")
    print(f"  上线 {len(turn_on)} 个（从空仓开始建仓）: {', '.join(turn_on) or '无'}")
    print(f"  下线并按 0 平仓 {len(turn_off)} 个: {', '.join(turn_off) or '无'}")
    if not turn_on and not turn_off:
        print("交易列表已经是这样，无需修改")
        return 0
    changes = {symbol: True for symbol in turn_on} | {symbol: False for symbol in turn_off}
    if not args.dry_run:
        confirm("按上面的列表执行，确认？", args.yes)
    reply = client.post(
        "/api/products/switch",
        {"products": changes, "recompute": not args.no_recompute, "dry_run": args.dry_run},
    )
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    return print_products(reply, args.json, set(changes))


def frequency_spec(client: Client, symbol: str, frequency: str, args) -> dict:
    detail = client.get(f"/api/products/{symbol}")
    spec = dict(detail["frequencies"][frequency])
    if args.rules:
        rules = load_json(args.rules)
        if not isinstance(rules, list):
            sys.exit("--rules 需要 JSON 数组")
        spec["rules"] = rules
    if args.enable:
        spec["enabled"] = True
    if args.disable:
        spec["enabled"] = False
    if args.lots is not None:
        spec["lots_per_rule"] = args.lots
    if args.algorithm:
        spec["position_algorithm"] = args.algorithm
    if not args.rules and not (args.enable or args.disable or args.lots or args.algorithm):
        sys.exit("没有要修改的内容：用 --rules / --enable / --disable / --lots / --algorithm")
    if args.rules and not args.disable:
        spec["enabled"] = True if spec["rules"] else False
    return spec


def cmd_factors(client: Client, args) -> int:
    symbol = args.symbol.upper()
    if args.frequency not in FREQUENCIES:
        sys.exit(f"频段只能是 {', '.join(FREQUENCIES)}")
    spec = None if args.remove else frequency_spec(client, symbol, args.frequency, args)
    if not args.dry_run:
        what = "删除（持仓按 0 平掉）" if args.remove else f"替换为 {len(spec['rules'])} 条规则，{'启用' if spec['enabled'] else '关闭'}"
        confirm(f"{symbol} {args.frequency}: {what}，保存后立即重算并推送，确认？", args.yes)
    reply = client.post(
        f"/api/products/{symbol}/factors",
        {"frequencies": {args.frequency: spec}, "recompute": not args.no_recompute, "dry_run": args.dry_run},
    )
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    return print_products(reply, args.json, {symbol})


def cmd_aggregate(client: Client, args) -> int:
    symbol = args.symbol.upper()
    detail = client.get(f"/api/products/{symbol}")
    aggregate = dict(detail.get("aggregate") or {})
    combination = dict(
        aggregate.get("combination") or {"open_long": 0.5, "open_short": -0.5, "close_long": -0.2, "close_short": 0.2}
    )
    if args.algorithm:
        aggregate["algorithm"] = args.algorithm
    if args.lots == "auto":
        aggregate.pop("lots", None)
    elif args.lots is not None:
        aggregate["lots"] = int(args.lots)
    for key in ("open_long", "open_short", "close_long", "close_short"):
        value = getattr(args, key)
        if value is not None:
            combination[key] = value
    aggregate["combination"] = combination
    aggregate.setdefault("algorithm", "v3")
    if not args.dry_run:
        confirm(f"{symbol} 品种合成改为 {json.dumps(aggregate, ensure_ascii=False)}，立即重算并推送，确认？", args.yes)
    reply = client.post(
        f"/api/products/{symbol}/factors",
        {"frequencies": {}, "aggregate": aggregate, "recompute": not args.no_recompute, "dry_run": args.dry_run},
    )
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    return print_products(reply, args.json, {symbol})


def cmd_recompute(client: Client, args) -> int:
    body = {}
    if args.symbols:
        body["products"] = symbols(args.symbols)
    if args.freq:
        body["frequencies"] = args.freq
    if not args.yes:
        confirm(f"立即重算 {', '.join(body.get('products', ['全部品种']))}（新目标会立即推送），确认？", args.yes)
    return print_products(client.post("/api/recompute", body), args.json)


def cmd_add(client: Client, args) -> int:
    symbol = args.symbol.upper()
    frequencies = {}
    if args.frequency:
        if args.frequency not in FREQUENCIES or not args.rules:
            sys.exit("add SYMBOL FREQ --rules FILE：频段需为 1h/1min/5min/15min，并提供规则")
        rules = load_json(args.rules)
        frequencies[args.frequency] = {"enabled": bool(rules), "rules": rules}
    reply = client.post(
        f"/api/products/{symbol}/factors",
        {"frequencies": frequencies, "recompute": False, "dry_run": args.dry_run},
    )
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    code = print_products(reply, args.json, {symbol})
    if code == 0 and not args.json:
        print(f"{symbol} 以下线状态创建；预热完成、确认因子后执行 `online {symbol}` 上线。")
    return code


def cmd_config(client: Client, args) -> int:
    if args.action == "get":
        text = json.dumps(client.get("/api/config"), ensure_ascii=False, indent=2) + "\n"
        if args.file:
            Path(args.file).write_text(text)
            print(f"已写入 {args.file}")
        else:
            sys.stdout.write(text)
        return 0
    if not args.file:
        sys.exit("config put FILE")
    body = load_json(args.file)
    if not isinstance(body, dict) or "products" not in body:
        sys.exit("文件需要 {\"products\": {...}}，可先用 `config get FILE` 导出再修改")
    body["dry_run"] = args.dry_run
    body.setdefault("recompute", not args.no_recompute)
    if not args.dry_run:
        current = {symbol for symbol, spec in client.get("/api/config")["products"].items() if spec.get("enabled")}
        wanted = {symbol for symbol, spec in body["products"].items() if spec.get("enabled")}
        off = sorted(current - wanted)
        confirm(
            "整份覆盖配置"
            + (f"；以下品种将下线并按 0 平仓: {', '.join(off)}" if off else "")
            + "，确认？",
            args.yes,
        )
    reply = client.post("/api/config", body)
    if args.dry_run:
        print("校验通过，未做任何修改")
        return 0
    return print_products(reply, args.json)


def cmd_manager(client: Client, args) -> int:
    reply = client.post("/api/manager/sync") if args.sync else client.get("/api/manager")
    print(json.dumps(reply, ensure_ascii=False, indent=2))
    return 0 if reply.get("state") in ("ok", "pending", "disabled") else 1


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__.split("\n\n")[0], epilog=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--url", default=os.environ.get("CN_CTA_URL", DEFAULT_URL), help="instance API (default %(default)s)")
    parser.add_argument("--token-file", type=Path, default=Path(os.environ.get("CN_CTA_TOKEN_FILE", DEFAULT_TOKEN)))
    parser.add_argument("--json", action="store_true", help="print raw JSON replies")
    sub = parser.add_subparsers(dest="command", required=True)

    def writes(p, recompute=True):
        p.add_argument("-y", "--yes", action="store_true", help="do not ask for confirmation")
        p.add_argument("--dry-run", action="store_true", help="validate only; change nothing")
        if recompute:
            p.add_argument("--no-recompute", action="store_true", help="save without re-deciding now")

    sub.add_parser("list", help="products and positions")
    p = sub.add_parser("show", help="one product's configuration")
    p.add_argument("symbol")
    p = sub.add_parser("status", help="live state")
    p.add_argument("symbol", nargs="?")
    p = sub.add_parser("roster", help="trade exactly these products; every other one goes off and to 0")
    p.add_argument("symbols", nargs="+")
    writes(p)
    for name, text in (("flatten", "take products off the roster; positions go to 0"), ("online", "put products on the roster")):
        p = sub.add_parser(name, help=text)
        p.add_argument("symbols", nargs="+")
        writes(p)
    p = sub.add_parser("factors", help="replace or remove one frequency")
    p.add_argument("symbol")
    p.add_argument("frequency")
    p.add_argument("--rules", help="JSON array file of rules, or - for stdin")
    p.add_argument("--remove", action="store_true", help="remove the frequency (position goes to 0)")
    p.add_argument("--enable", action="store_true")
    p.add_argument("--disable", action="store_true")
    p.add_argument("--lots", type=int, help="lots_per_rule of this frequency (per_frequency mode)")
    p.add_argument("--algorithm", choices=("v0", "v1", "v2"), help="position_algorithm of this frequency")
    writes(p)
    p = sub.add_parser("aggregate", help="product combination (v3 / per_frequency, lots, thresholds)")
    p.add_argument("symbol")
    p.add_argument("--algorithm", choices=("v3", "per_frequency"))
    p.add_argument("--lots", help="product lots, or auto")
    for key in ("open_long", "open_short", "close_long", "close_short"):
        p.add_argument("--" + key.replace("_", "-"), dest=key, type=float)
    writes(p)
    p = sub.add_parser("recompute", help="re-decide the newest closed bar now")
    p.add_argument("symbols", nargs="*")
    p.add_argument("--freq", action="append", choices=FREQUENCIES)
    p.add_argument("-y", "--yes", action="store_true")
    p = sub.add_parser("add", help="create a product new to the instance (off the roster)")
    p.add_argument("symbol")
    p.add_argument("frequency", nargs="?")
    p.add_argument("--rules")
    p.add_argument("--dry-run", action="store_true")
    p = sub.add_parser("config", help="whole configuration")
    p.add_argument("action", choices=("get", "put"))
    p.add_argument("file", nargs="?")
    writes(p)
    p = sub.add_parser("manager", help="Manager binding status")
    p.add_argument("--sync", action="store_true", help="bind now")

    args = parser.parse_args()
    client = Client(args.url, args.token_file)
    handlers = {
        "list": cmd_list,
        "show": cmd_show,
        "status": cmd_status,
        "roster": cmd_roster,
        "flatten": lambda c, a: cmd_switch(c, a, False),
        "online": lambda c, a: cmd_switch(c, a, True),
        "factors": cmd_factors,
        "aggregate": cmd_aggregate,
        "recompute": cmd_recompute,
        "add": cmd_add,
        "config": cmd_config,
        "manager": cmd_manager,
    }
    try:
        return handlers[args.command](client, args)
    except ApiError as error:
        return report_error(error)


if __name__ == "__main__":
    sys.exit(main())
