#!/usr/bin/env python3
"""Flatten Bybit Unified Trading Account positions (FR arb cleanup).

Self-contained: no imports from other scripts in this repo.

Four-phase pipeline per symbol (no dust convert):
  Phase R — explicit /v5/account/no-convert-repay (per repo memory; buying back
            alone updates walletBalance but does NOT zero borrowAmount/LTV/IM)
  Phase U — USDT perpetual (category=linear) MARKET align/close
  Phase B — clear-mode only — spot BUY (category=spot), THEN explicit repay
  Phase S — clear-mode only — spot SELL for USDT

Modes:
  align (default) — net_qty = walletBalance - borrowAmount + linear_position = 0;
                    linear order is allowed to add/flip to match spot exposure
  clear           — close linear to 0 with reduceOnly; B or S to drain asset

Behavior:
  - CWD basename must match ^bybit_fr_ or ^bybit-intra-.
  - Auto-sources ./env.sh; BYBIT_API_KEY/SECRET — env.sh always wins.
  - Binds all Bybit HTTP requests to local_ips[0] from ./trade_engine.toml.
  - Dry-run by default; --execute required.

Progressive chunks (clear mode only):
  --max-notional-usdt N caps every order (linear close, spot buyback, spot
  selldown) at N USDT worth of base asset, priced from a fresh public ticker.
  The last stdout line is always `FLATTEN_CHUNK {json}` once planning ran, so
  a caller can decide whether another chunk is needed (capped=true).

Usage:
  python3 scripts/flatten_bybit_pm.py --symbols BTCUSDT,ETHUSDT
  python3 scripts/flatten_bybit_pm.py --symbols BTCUSDT --mode clear --execute
  python3 scripts/flatten_bybit_pm.py --symbols BTCUSDT --mode clear --execute \
      --max-notional-usdt 200
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import http.client
import ipaddress
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_UP
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - deployed hosts use Python 3.11+
    tomllib = None  # type: ignore[assignment]


BYBIT_BASE = os.environ.get("BYBIT_API_BASE", "https://api.bybit.com").rstrip("/")
RECV_WINDOW_MS = "5000"

ENV_DIR_PATTERN = re.compile(r"^(bybit_fr_|bybit[-_]intra[-_])")
AUTHORITATIVE_KEYS = ("BYBIT_API_KEY", "BYBIT_API_SECRET")
TRADE_ENGINE_CFG_NAMES = ("trade_engine.toml", "trade engine.toml")
ZERO = Decimal("0")
_HTTP_OPENER: Optional[urllib.request.OpenerDirector] = None


@dataclass
class SymbolSpec:
    symbol: str           # BTCUSDT (used as-is by both spot & linear)
    asset: str            # BTC
    spot_qty_step: Decimal
    spot_min_qty: Decimal
    linear_qty_step: Decimal
    linear_min_qty: Decimal
    spot_min_notional: Decimal = ZERO     # spot lotSizeFilter.minOrderAmt (USDT)
    linear_min_notional: Decimal = ZERO   # linear lotSizeFilter.minNotionalValue (USDT)


@dataclass
class SymbolState:
    spec: SymbolSpec
    free: Decimal              # walletBalance (>=0 for normal coins; bybit reports negatives if shorted)
    borrowed: Decimal          # borrowAmount (positive)
    interest: Decimal          # accruedInterest
    linear_position: Decimal   # signed base-coin qty


@dataclass
class SymbolPlan:
    state: SymbolState
    repay_amt: Decimal
    free_after: Decimal
    borrow_after: Decimal
    net_qty: Decimal
    linear_side: Optional[str]
    linear_qty: Decimal
    linear_reduce_only: bool
    linear_skip_reason: Optional[str]
    buyback_amt: Decimal
    buyback_skip_reason: Optional[str]
    selldown_amt: Decimal
    selldown_skip_reason: Optional[str]
    cap_price: Optional[Decimal] = None   # reference price used for --max-notional-usdt
    cap_base: Optional[Decimal] = None    # max_notional_usdt / cap_price
    capped: bool = False                  # any leg reduced by the cap
    buyback_capped: bool = False
    cap_notes: List[str] = field(default_factory=list)


@dataclass
class PhaseOutcome:
    ok: Optional[bool] = None
    err: str = ""


@dataclass
class SymbolResult:
    plan: SymbolPlan
    repay: PhaseOutcome = field(default_factory=PhaseOutcome)
    linear: PhaseOutcome = field(default_factory=PhaseOutcome)
    buyback: PhaseOutcome = field(default_factory=PhaseOutcome)
    post_buyback_repay: PhaseOutcome = field(default_factory=PhaseOutcome)
    selldown: PhaseOutcome = field(default_factory=PhaseOutcome)


# -------------------- helpers --------------------


class SourceAddressHTTPHandler(urllib.request.HTTPHandler):
    def __init__(self, local_address: str):
        super().__init__()
        self._source_address = (local_address, 0)

    def http_open(self, req):
        return self.do_open(
            lambda host, **kwargs: http.client.HTTPConnection(
                host, source_address=self._source_address, **kwargs
            ),
            req,
        )


class SourceAddressHTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, local_address: str):
        super().__init__()
        self._source_address = (local_address, 0)

    def https_open(self, req):
        return self.do_open(
            lambda host, **kwargs: http.client.HTTPSConnection(
                host, source_address=self._source_address, **kwargs
            ),
            req,
        )


def load_trade_engine_local_address(env_dir: str) -> Tuple[str, Path]:
    root = Path(env_dir)
    configs = [root / name for name in TRADE_ENGINE_CFG_NAMES if (root / name).is_file()]
    if not configs:
        names = " or ".join(TRADE_ENGINE_CFG_NAMES)
        sys.exit(f"[ERROR] missing {names} in {root}; refusing unbound Bybit requests")
    if len(configs) > 1:
        joined = ", ".join(str(path) for path in configs)
        sys.exit(f"[ERROR] multiple trade engine configs found: {joined}")
    if tomllib is None:
        sys.exit("[ERROR] Python 3.11+ is required to parse trade_engine.toml")

    path = configs[0]
    try:
        with path.open("rb") as fh:
            config = tomllib.load(fh)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        sys.exit(f"[ERROR] failed to read {path}: {exc}")

    local_ips = config.get("local_ips")
    if not isinstance(local_ips, list) or not local_ips:
        sys.exit(f"[ERROR] {path} must provide a non-empty local_ips array")
    local_address = str(local_ips[0]).strip()
    try:
        parsed = ipaddress.ip_address(local_address)
    except ValueError as exc:
        sys.exit(f"[ERROR] invalid {path} local_ips[0]={local_address!r}: {exc}")
    if parsed.is_unspecified:
        sys.exit(f"[ERROR] {path} local_ips[0] cannot be {local_address}")
    return local_address, path


def configure_http_source(local_address: str) -> None:
    global _HTTP_OPENER
    _HTTP_OPENER = urllib.request.build_opener(
        SourceAddressHTTPHandler(local_address),
        SourceAddressHTTPSHandler(local_address),
    )


def decimal_or(value, default="0"):
    if value in (None, ""):
        return Decimal(default)
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return Decimal(default)


def floor_to_step(value, step):
    if step <= 0:
        return value
    return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def ceil_to_step(value, step):
    if step <= 0:
        return value
    return (value / step).to_integral_value(rounding=ROUND_UP) * step


def format_decimal(value):
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def http_request(url, *, method="GET", headers=None, data=None, timeout=15):
    if _HTTP_OPENER is None:
        raise RuntimeError("HTTP source address is not configured")
    req = urllib.request.Request(url, data=data, method=method.upper())
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with _HTTP_OPENER.open(req, timeout=timeout) as resp:
            return resp.getcode(), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")
    except Exception as exc:  # noqa: BLE001
        return 0, str(exc)


def bybit_sign(api_key, api_secret, timestamp_ms, recv_window, payload):
    raw = f"{timestamp_ms}{api_key}{recv_window}{payload}"
    return hmac.new(api_secret.encode("utf-8"), raw.encode("utf-8"), hashlib.sha256).hexdigest()


def bybit_private(method, path, api_key, api_secret, *, query=None, body=None, timeout=15):
    method = method.upper()
    query_str = ""
    body_str = ""
    if method == "GET" and query:
        # Use sorted, key=value joined by & (Bybit V5 signing)
        items = sorted(query.items(), key=lambda kv: kv[0])
        query_str = "&".join(f"{k}={v}" for k, v in items)
    elif method != "GET" and body is not None:
        body_str = json.dumps(body, ensure_ascii=False, separators=(",", ":"))

    payload = query_str if method == "GET" else body_str
    ts_ms = str(int(time.time() * 1000))
    sig = bybit_sign(api_key, api_secret, ts_ms, RECV_WINDOW_MS, payload)
    url = f"{BYBIT_BASE}{path}"
    if query_str:
        url = f"{url}?{query_str}"
    headers = {
        "X-BAPI-API-KEY": api_key,
        "X-BAPI-SIGN": sig,
        "X-BAPI-SIGN-TYPE": "2",
        "X-BAPI-TIMESTAMP": ts_ms,
        "X-BAPI-RECV-WINDOW": RECV_WINDOW_MS,
        "Content-Type": "application/json",
    }
    return http_request(
        url, method=method, headers=headers,
        data=None if method == "GET" else body_str.encode("utf-8"),
        timeout=timeout,
    )


def bybit_ok(body: str) -> Tuple[bool, str]:
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        return False, "non-json"
    code = parsed.get("retCode")
    if code == 0:
        return True, ""
    return False, f"retCode={code} retMsg={parsed.get('retMsg', '')}"


def check_env_safety() -> str:
    cwd_name = os.path.basename(os.path.normpath(os.getcwd()))
    if not ENV_DIR_PATTERN.match(cwd_name):
        sys.stderr.write(
            f"[ERROR] CWD basename must match ^bybit_fr_ or ^bybit-intra-, got {cwd_name!r} "
            f"(CWD={os.getcwd()}). Aborting for safety.\n"
        )
        sys.exit(2)
    return cwd_name


def auto_source_env_sh() -> None:
    env_path = os.path.join(os.getcwd(), "env.sh")
    if not os.path.isfile(env_path):
        return
    proc = subprocess.run(
        ["bash", "-lc", f"set -a; source {env_path} >/dev/null 2>&1; env -0"],
        check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    if proc.returncode != 0:
        return
    for item in proc.stdout.split(b"\0"):
        if not item or b"=" not in item:
            continue
        key_b, value_b = item.split(b"=", 1)
        key = key_b.decode("utf-8", errors="ignore")
        new_value = value_b.decode("utf-8", errors="replace")
        if key in AUTHORITATIVE_KEYS:
            old = os.environ.get(key)
            if old and old != new_value:
                sys.stderr.write(
                    f"[WARN] env.sh overrides existing {key} from process env "
                    f"(env.sh wins to prevent cross-account ops)\n"
                )
            os.environ[key] = new_value
        else:
            if key in os.environ:
                continue
            os.environ[key] = new_value


def load_credentials() -> Tuple[str, str]:
    k = os.environ.get("BYBIT_API_KEY", "").strip()
    s = os.environ.get("BYBIT_API_SECRET", "").strip()
    if not k or not s:
        sys.stderr.write("[ERROR] missing BYBIT_API_KEY / BYBIT_API_SECRET.\n")
        sys.exit(2)
    return k, s


def parse_symbols(raw: str) -> List[str]:
    out = []
    for tok in raw.split(","):
        s = tok.strip().upper()
        if s:
            out.append(s)
    if not out:
        sys.exit("[ERROR] --symbols produced empty list")
    return out


def split_usdt(symbol: str) -> str:
    if symbol.endswith("USDT"):
        return symbol[:-4]
    sys.exit(f"[ERROR] only USDT-quoted symbols supported, got {symbol!r}")


# -------------------- state fetch --------------------


def fetch_instrument_specs(category: str, symbols: List[str]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for sym in symbols:
        status, body = http_request(
            f"{BYBIT_BASE}/v5/market/instruments-info?category={category}&symbol={sym}",
            timeout=15,
        )
        if not (200 <= status < 300):
            sys.exit(f"[ERROR] instruments-info {category} {sym} status={status} body={body}")
        parsed = json.loads(body)
        if parsed.get("retCode") != 0:
            sys.exit(f"[ERROR] instruments-info {category} {sym}: {body}")
        rows = parsed.get("result", {}).get("list", []) or []
        if not rows:
            sys.exit(f"[ERROR] no instrument info for {category} {sym}")
        out[sym] = rows[0]
    return out


def fetch_specs(symbols: List[str]) -> Dict[str, SymbolSpec]:
    spot = fetch_instrument_specs("spot", symbols)
    linear = fetch_instrument_specs("linear", symbols)
    out: Dict[str, SymbolSpec] = {}
    for sym in symbols:
        sp_lot = spot[sym].get("lotSizeFilter", {}) or {}
        ln_lot = linear[sym].get("lotSizeFilter", {}) or {}
        out[sym] = SymbolSpec(
            symbol=sym,
            asset=split_usdt(sym),
            spot_qty_step=decimal_or(sp_lot.get("basePrecision") or sp_lot.get("qtyStep"), "1"),
            spot_min_qty=decimal_or(sp_lot.get("minOrderQty"), "0"),
            linear_qty_step=decimal_or(ln_lot.get("qtyStep"), "1"),
            linear_min_qty=decimal_or(ln_lot.get("minOrderQty"), "0"),
            spot_min_notional=decimal_or(sp_lot.get("minOrderAmt"), "0"),
            linear_min_notional=decimal_or(ln_lot.get("minNotionalValue"), "0"),
        )
    return out


def _ticker_price(category: str, sym: str, key: str) -> Optional[Decimal]:
    status, body = http_request(
        f"{BYBIT_BASE}/v5/market/tickers?category={category}&symbol={sym}",
        timeout=15,
    )
    if not (200 <= status < 300):
        sys.stderr.write(f"[WARN] tickers {category} {sym} status={status} body={body}\n")
        return None
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        sys.stderr.write(f"[WARN] tickers {category} {sym}: non-json body={body}\n")
        return None
    if parsed.get("retCode") != 0:
        sys.stderr.write(f"[WARN] tickers {category} {sym}: {body}\n")
        return None
    rows = parsed.get("result", {}).get("list", []) or []
    if not rows:
        return None
    price = decimal_or(rows[0].get(key), "0")
    if not price.is_finite() or price <= 0:
        return None
    return price


def fetch_reference_price(sym: str) -> Decimal:
    """Public price for notional capping: spot lastPrice, else linear markPrice."""
    price = _ticker_price("spot", sym, "lastPrice")
    if price is None:
        price = _ticker_price("linear", sym, "markPrice")
    if price is None or not price.is_finite() or price <= 0:
        sys.exit(f"[ERROR] no finite positive reference price for {sym} (spot lastPrice / linear markPrice)")
    return price


def fetch_wallet(api_key, api_secret) -> Dict[str, Tuple[Decimal, Decimal, Decimal]]:
    try:
        return fetch_wallet_or_raise(api_key, api_secret)
    except RuntimeError as exc:
        sys.exit(f"[ERROR] {exc}")


def fetch_wallet_or_raise(api_key, api_secret) -> Dict[str, Tuple[Decimal, Decimal, Decimal]]:
    status, body = bybit_private(
        "GET", "/v5/account/wallet-balance", api_key, api_secret,
        query={"accountType": "UNIFIED"},
    )
    if not (200 <= status < 300):
        raise RuntimeError(f"wallet-balance status={status} body={body}")
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"wallet-balance non-json body={body}") from exc
    if parsed.get("retCode") != 0:
        raise RuntimeError(f"wallet-balance: {body}")
    out: Dict[str, Tuple[Decimal, Decimal, Decimal]] = {}
    for account in parsed.get("result", {}).get("list", []) or []:
        for c in account.get("coin", []) or []:
            coin = str(c.get("coin", "")).upper()
            if not coin:
                continue
            wallet = decimal_or(c.get("walletBalance"))
            borrowed = decimal_or(c.get("borrowAmount"))
            interest = decimal_or(c.get("accruedInterest"))
            out[coin] = (wallet, borrowed, interest)
    return out


def fetch_linear_positions(symbols: List[str], api_key, api_secret) -> Dict[str, Decimal]:
    out: Dict[str, Decimal] = {}
    for sym in symbols:
        status, body = bybit_private(
            "GET", "/v5/position/list", api_key, api_secret,
            query={"category": "linear", "symbol": sym},
        )
        if not (200 <= status < 300):
            sys.stderr.write(f"[WARN] position list {sym} status={status} body={body}\n")
            out[sym] = ZERO
            continue
        parsed = json.loads(body)
        if parsed.get("retCode") != 0:
            sys.stderr.write(f"[WARN] position list {sym}: {body}\n")
            out[sym] = ZERO
            continue
        total = ZERO
        for row in parsed.get("result", {}).get("list", []) or []:
            size = decimal_or(row.get("size"))
            side = str(row.get("side", "")).lower()
            if size == 0:
                continue
            if side == "sell":
                total -= size
            else:
                total += size
        out[sym] = total
    return out


# -------------------- planning --------------------


def plan_symbol(state: SymbolState, mode: str) -> SymbolPlan:
    spec = state.spec
    free = max(state.free, ZERO)   # use positive part for "free" semantics
    borrowed = state.borrowed
    interest = state.interest
    pos = state.linear_position

    repay_amt = min(free, borrowed) if (free > 0 and borrowed > 0) else ZERO
    free_after = free - repay_amt
    borrow_after = borrowed - repay_amt
    net_qty = free_after - borrow_after + pos

    linear_side: Optional[str] = None
    linear_qty = ZERO
    linear_reduce_only = mode == "clear"
    linear_skip: Optional[str] = None
    buyback_amt = ZERO
    buyback_skip: Optional[str] = None
    selldown_amt = ZERO
    selldown_skip: Optional[str] = None

    if mode == "align":
        delta = -net_qty
    else:
        delta = -pos

    if delta == 0:
        linear_skip = "no linear action needed (target delta is zero)"
    else:
        linear_side = "Buy" if delta > 0 else "Sell"
        target = abs(delta)
        linear_qty = floor_to_step(target, spec.linear_qty_step)
        if linear_qty < spec.linear_min_qty:
            linear_skip = (
                f"qty {format_decimal(linear_qty)} < min "
                f"{format_decimal(spec.linear_min_qty)}: dust below threshold"
            )
            linear_qty = ZERO
            linear_side = None
        elif linear_reduce_only and linear_side == "Sell" and pos <= 0:
            linear_skip = f"reduceOnly Sell needs pos>0, have {format_decimal(pos)}"
            linear_qty = ZERO
            linear_side = None
        elif linear_reduce_only and linear_side == "Buy" and pos >= 0:
            linear_skip = f"reduceOnly Buy needs pos<0, have {format_decimal(pos)}"
            linear_qty = ZERO
            linear_side = None

    if mode == "clear":
        if borrow_after > 0:
            owed = borrow_after + interest
            buyback_amt = ceil_to_step(owed, spec.spot_qty_step)
            if buyback_amt < spec.spot_min_qty:
                buyback_skip = (
                    f"buyback qty {format_decimal(buyback_amt)} < min "
                    f"{format_decimal(spec.spot_min_qty)} (owed={format_decimal(owed)})"
                )
                buyback_amt = ZERO
        elif free_after > 0:
            selldown_amt = floor_to_step(free_after, spec.spot_qty_step)
            if selldown_amt < spec.spot_min_qty:
                selldown_skip = (
                    f"selldown qty {format_decimal(selldown_amt)} < min "
                    f"{format_decimal(spec.spot_min_qty)} (free_after={format_decimal(free_after)})"
                )
                selldown_amt = ZERO

    return SymbolPlan(
        state=state,
        repay_amt=repay_amt,
        free_after=free_after,
        borrow_after=borrow_after,
        net_qty=net_qty,
        linear_side=linear_side,
        linear_qty=linear_qty,
        linear_reduce_only=linear_reduce_only,
        linear_skip_reason=linear_skip,
        buyback_amt=buyback_amt,
        buyback_skip_reason=buyback_skip,
        selldown_amt=selldown_amt,
        selldown_skip_reason=selldown_skip,
    )


def cap_leg_qty(amount: Decimal, cap_base: Decimal, step: Decimal, min_qty: Decimal,
                min_notional: Decimal, price: Decimal) -> Tuple[Decimal, bool]:
    """Cap one order to cap_base (rounded down to step); never below the leg's
    minimum order size, never above the uncapped amount. Returns (qty, capped)."""
    if amount <= 0:
        return amount, False
    capped_qty = floor_to_step(cap_base, step)
    min_base = min_qty
    if min_notional > 0:
        min_base = max(min_base, min_notional / price)
    min_base = ceil_to_step(min_base, step)
    if capped_qty < min_base:
        capped_qty = min_base
    # A remainder too small to be ordered later is taken in this chunk instead.
    if capped_qty >= amount or amount - capped_qty < min_base:
        return amount, False
    return capped_qty, True


def apply_notional_cap(plan: SymbolPlan, max_notional: Decimal, price: Decimal) -> SymbolPlan:
    """Cap every order-placing leg to max_notional USDT worth of base asset.
    Repay (from existing balance) is not an order and is never capped."""
    spec = plan.state.spec
    cap_base = max_notional / price
    plan.cap_price = price
    plan.cap_base = cap_base

    def leg(label, amount, step, min_qty, min_notional):
        qty, capped = cap_leg_qty(amount, cap_base, step, min_qty, min_notional, price)
        if capped:
            plan.capped = True
            plan.cap_notes.append(
                f"{label} {format_decimal(amount)}->{format_decimal(qty)}"
            )
        return qty, capped

    if plan.linear_side and not plan.linear_skip_reason:
        plan.linear_qty, _ = leg(
            "linear", plan.linear_qty, spec.linear_qty_step,
            spec.linear_min_qty, spec.linear_min_notional,
        )
    if not plan.buyback_skip_reason:
        plan.buyback_amt, plan.buyback_capped = leg(
            "buyback", plan.buyback_amt, spec.spot_qty_step,
            spec.spot_min_qty, spec.spot_min_notional,
        )
    if not plan.selldown_skip_reason:
        plan.selldown_amt, _ = leg(
            "selldown", plan.selldown_amt, spec.spot_qty_step,
            spec.spot_min_qty, spec.spot_min_notional,
        )
    return plan


def flatten_chunk_line(max_notional: Optional[Decimal], plans: List[SymbolPlan]) -> str:
    payload = {
        "max_notional_usdt": float(max_notional) if max_notional is not None else None,
        "capped": any(p.capped for p in plans),
        "symbols": {
            p.state.spec.symbol: {
                "price": float(p.cap_price) if p.cap_price is not None else None,
                "capped": p.capped,
            }
            for p in plans
        },
    }
    return "FLATTEN_CHUNK " + json.dumps(payload, separators=(",", ":"))


def emit_flatten_chunk(max_notional: Optional[Decimal], plans: List[SymbolPlan]) -> None:
    print(flatten_chunk_line(max_notional, plans), flush=True)


# -------------------- printing --------------------


def print_plan(env_name, mode, plans: List[SymbolPlan], execute: bool) -> None:
    print(f"[info] env={env_name} mode={mode} execute={execute}")
    print()
    header = (
        f"{'Symbol':<12} {'Asset':<6} {'Wallet':>14} {'Borrowed':>14} {'Interest':>10} "
        f"{'Pos':>14} {'Repay':>12} {'Net':>12} {'Lin Side':>9} {'Lin Qty':>14} "
        f"{'Lin RO':>6} {'Buyback':>12} {'Selldown':>12} Notes"
    )
    print(header)
    print("-" * len(header))
    for p in plans:
        s = p.state
        notes = []
        if p.linear_skip_reason:
            notes.append(f"linear_skip: {p.linear_skip_reason}")
        if p.buyback_skip_reason:
            notes.append(f"buyback_skip: {p.buyback_skip_reason}")
        if p.selldown_skip_reason:
            notes.append(f"selldown_skip: {p.selldown_skip_reason}")
        if mode != "clear" and p.borrow_after > 0:
            notes.append(f"leftover_borrow={format_decimal(p.borrow_after)}")
        if p.cap_base is not None:
            cap_note = (
                f"cap: price={format_decimal(p.cap_price)} "
                f"cap_base={format_decimal(p.cap_base.quantize(Decimal('1e-8'), rounding=ROUND_DOWN))}"
            )
            if p.cap_notes:
                cap_note += " capped " + ", ".join(p.cap_notes)
            else:
                cap_note += " (not binding)"
            notes.append(cap_note)
        print(
            f"{s.spec.symbol:<12} {s.spec.asset:<6} "
            f"{format_decimal(s.free):>14} "
            f"{format_decimal(s.borrowed):>14} "
            f"{format_decimal(s.interest):>10} "
            f"{format_decimal(s.linear_position):>14} "
            f"{format_decimal(p.repay_amt):>12} "
            f"{format_decimal(p.net_qty):>12} "
            f"{(p.linear_side or '-'):>9} "
            f"{format_decimal(p.linear_qty):>14} "
            f"{str(p.linear_reduce_only).lower():>6} "
            f"{format_decimal(p.buyback_amt):>12} "
            f"{format_decimal(p.selldown_amt):>12} "
            f"{'; '.join(notes)}"
        )
    print("-" * len(header))


def print_report(env_name, mode, results: List[SymbolResult]) -> int:
    print()
    print(f"[report] env={env_name} mode={mode}")
    print()
    header = (
        f"{'Symbol':<12} {'Repay':>8} {'Linear':>8} {'Buyback':>8} {'PostRepay':>10} {'Selldown':>10} Details"
    )
    print(header)
    print("-" * len(header))
    failures = 0
    for r in results:
        details = []
        for label, outcome in (
            ("repay", r.repay),
            ("linear", r.linear),
            ("buyback", r.buyback),
            ("post_buyback_repay", r.post_buyback_repay),
            ("selldown", r.selldown),
        ):
            if outcome.ok is False and outcome.err:
                details.append(f"{label}: {outcome.err}")
                failures += 1

        def tag(o: PhaseOutcome) -> str:
            if o.ok is None:
                return "-"
            return "OK" if o.ok else "ERR"

        print(
            f"{r.plan.state.spec.symbol:<12} "
            f"{tag(r.repay):>8} {tag(r.linear):>8} {tag(r.buyback):>8} "
            f"{tag(r.post_buyback_repay):>10} {tag(r.selldown):>10} "
            f"{'; '.join(details)}"
        )
    print("-" * len(header))
    return failures


# -------------------- execution --------------------


def submit_no_convert_repay(api_key, api_secret, coin: str) -> PhaseOutcome:
    body = {"coin": coin, "repaymentType": "FLEXIBLE"}
    print(f"\n[repay] {coin} repaymentType=FLEXIBLE (no-convert)")
    status, resp = bybit_private(
        "POST", "/v5/account/no-convert-repay", api_key, api_secret, body=body,
    )
    ok_http = 200 <= status < 300
    ok_ret, brief = bybit_ok(resp)
    ok = ok_http and ok_ret
    print(f"  [{'OK' if ok else 'ERR'}] status={status} {brief}")
    print(f"  {resp}")
    return PhaseOutcome(ok=ok, err="" if ok else f"status={status} {brief}"[:200])


def execute_repay(plan: SymbolPlan, api_key, api_secret) -> PhaseOutcome:
    if plan.repay_amt <= 0:
        return PhaseOutcome(ok=None)
    # no-convert-repay doesn't take amount — repays whatever is possible against the borrow
    return submit_no_convert_repay(api_key, api_secret, plan.state.spec.asset)


def execute_linear(plan: SymbolPlan, api_key, api_secret) -> PhaseOutcome:
    if plan.linear_skip_reason or plan.linear_qty <= 0 or not plan.linear_side:
        return PhaseOutcome(ok=None)
    sym = plan.state.spec.symbol
    qty = format_decimal(plan.linear_qty)
    body = {
        "category": "linear",
        "symbol": sym,
        "side": plan.linear_side,
        "orderType": "Market",
        "qty": qty,
        "reduceOnly": plan.linear_reduce_only,
        "timeInForce": "IOC",
    }
    print(f"\n[linear] {sym} {plan.linear_side} qty={qty} reduceOnly={str(plan.linear_reduce_only).lower()}")
    status, resp = bybit_private("POST", "/v5/order/create", api_key, api_secret, body=body)
    ok_http = 200 <= status < 300
    ok_ret, brief = bybit_ok(resp)
    ok = ok_http and ok_ret
    print(f"  [{'OK' if ok else 'ERR'}] status={status} {brief}")
    print(f"  {resp}")
    return PhaseOutcome(ok=ok, err="" if ok else f"status={status} {brief}"[:200])


def execute_buyback(plan: SymbolPlan, api_key, api_secret) -> PhaseOutcome:
    if plan.buyback_skip_reason or plan.buyback_amt <= 0:
        return PhaseOutcome(ok=None)
    sym = plan.state.spec.symbol
    qty = format_decimal(plan.buyback_amt)
    body = {
        "category": "spot",
        "symbol": sym,
        "side": "Buy",
        "orderType": "Market",
        "qty": qty,
        "marketUnit": "baseCoin",
    }
    print(f"\n[buyback] {sym} Buy qty={qty} (base) category=spot")
    status, resp = bybit_private("POST", "/v5/order/create", api_key, api_secret, body=body)
    ok_http = 200 <= status < 300
    ok_ret, brief = bybit_ok(resp)
    ok = ok_http and ok_ret
    print(f"  [{'OK' if ok else 'ERR'}] status={status} {brief}")
    print(f"  {resp}")
    return PhaseOutcome(ok=ok, err="" if ok else f"status={status} {brief}"[:200])


def execute_selldown(plan: SymbolPlan, api_key, api_secret) -> PhaseOutcome:
    if plan.selldown_skip_reason or plan.selldown_amt <= 0:
        return PhaseOutcome(ok=None)
    sym = plan.state.spec.symbol
    qty = format_decimal(plan.selldown_amt)
    body = {
        "category": "spot",
        "symbol": sym,
        "side": "Sell",
        "orderType": "Market",
        "qty": qty,
        "marketUnit": "baseCoin",
    }
    print(f"\n[selldown] {sym} Sell qty={qty} (base) category=spot")
    status, resp = bybit_private("POST", "/v5/order/create", api_key, api_secret, body=body)
    ok_http = 200 <= status < 300
    ok_ret, brief = bybit_ok(resp)
    ok = ok_http and ok_ret
    print(f"  [{'OK' if ok else 'ERR'}] status={status} {brief}")
    print(f"  {resp}")
    return PhaseOutcome(ok=ok, err="" if ok else f"status={status} {brief}"[:200])


# -------------------- main --------------------


def _decimal_arg(text: str) -> Decimal:
    try:
        value = Decimal(text)
    except (InvalidOperation, ValueError):
        raise argparse.ArgumentTypeError(f"invalid decimal: {text!r}")
    if not value.is_finite():
        raise argparse.ArgumentTypeError(f"must be finite: {text!r}")
    return value


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Flatten Bybit UTA positions (repay + linear close + buyback/selldown)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--symbols", required=True,
                        help="Comma-separated symbol list (BTCUSDT,...); USDT-quoted only")
    parser.add_argument("--mode", choices=["align", "clear"], default="align")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--max-notional-usdt", type=_decimal_arg, default=None,
                        help="clear mode only: cap each order at this USDT notional "
                             "(progressive chunks); price from public ticker")
    args = parser.parse_args()
    if args.max_notional_usdt is not None:
        if args.max_notional_usdt <= 0:
            parser.error("--max-notional-usdt must be > 0")
        if args.mode != "clear":
            parser.error("--max-notional-usdt is only allowed with --mode clear")
    return args


def execute_capped_buyback_and_repay(r: SymbolResult, api_key, api_secret) -> None:
    """Capped buyback only covers part of the borrow: measure what was actually
    bought (wallet delta, net of fees) and only repay if something is repayable."""
    p = r.plan
    asset = p.state.spec.asset
    try:
        pre = fetch_wallet_or_raise(api_key, api_secret)
    except RuntimeError as exc:
        r.buyback = PhaseOutcome(ok=False, err=f"pre-buyback wallet fetch failed: {exc}"[:200])
        return
    pre_wallet = pre.get(asset, (ZERO, ZERO, ZERO))[0]
    r.buyback = execute_buyback(p, api_key, api_secret)
    if not r.buyback.ok:
        return
    time.sleep(1.0)
    try:
        post = fetch_wallet_or_raise(api_key, api_secret)
    except RuntimeError as exc:
        r.post_buyback_repay = PhaseOutcome(
            ok=False, err=f"post-buyback wallet fetch failed: {exc}"[:200],
        )
        return
    post_wallet, post_borrow, _ = post.get(asset, (ZERO, ZERO, ZERO))
    bought = post_wallet - pre_wallet
    repayable = min(bought, post_borrow)
    print(
        f"  [capped] {asset} wallet {format_decimal(pre_wallet)}->{format_decimal(post_wallet)} "
        f"bought_net={format_decimal(bought)} borrow={format_decimal(post_borrow)} "
        f"repayable={format_decimal(max(repayable, ZERO))}"
    )
    if repayable <= 0:
        print(f"  [skip] post-buyback repay {asset}: nothing repayable yet")
        return
    # no-convert-repay takes no amount: it repays at most what is available.
    r.post_buyback_repay = submit_no_convert_repay(api_key, api_secret, asset)


def main() -> None:
    args = parse_args()
    env_name = check_env_safety()
    auto_source_env_sh()
    api_key, api_secret = load_credentials()
    symbols = parse_symbols(args.symbols)
    local_address, trade_engine_config = load_trade_engine_local_address(os.getcwd())
    configure_http_source(local_address)
    print(
        f"[info] Bybit REST source local IP: {local_address} "
        f"({trade_engine_config} local_ips[0])"
    )

    specs = fetch_specs(symbols)
    prices: Dict[str, Decimal] = {}
    if args.max_notional_usdt is not None:
        for sym in symbols:
            prices[sym] = fetch_reference_price(sym)
    balances = fetch_wallet(api_key, api_secret)
    positions = fetch_linear_positions(symbols, api_key, api_secret)

    plans: List[SymbolPlan] = []
    for sym in symbols:
        spec = specs[sym]
        free, borrowed, interest = balances.get(spec.asset, (ZERO, ZERO, ZERO))
        pos = positions.get(sym, ZERO)
        state = SymbolState(
            spec=spec, free=free, borrowed=borrowed, interest=interest,
            linear_position=pos,
        )
        plan = plan_symbol(state, args.mode)
        if args.max_notional_usdt is not None:
            apply_notional_cap(plan, args.max_notional_usdt, prices[sym])
        plans.append(plan)

    print_plan(env_name, args.mode, plans, args.execute)
    if not args.execute:
        print("\nDry-run. Pass --execute to actually run.")
        emit_flatten_chunk(args.max_notional_usdt, plans)
        return

    print("\n" + "=" * 60)
    print("EXECUTING")
    print("=" * 60)

    results_by_symbol: Dict[str, SymbolResult] = {
        p.state.spec.symbol: SymbolResult(plan=p) for p in plans
    }

    print("\n--- Phase R: no-convert-repay ---")
    for p in plans:
        r = results_by_symbol[p.state.spec.symbol]
        r.repay = execute_repay(p, api_key, api_secret)

    print("\n--- Phase U: linear align/close ---")
    for p in plans:
        r = results_by_symbol[p.state.spec.symbol]
        r.linear = execute_linear(p, api_key, api_secret)

    if args.mode == "clear":
        print("\n--- Phase B: spot buyback + explicit post-buyback no-convert-repay ---")
        for p in plans:
            r = results_by_symbol[p.state.spec.symbol]
            if p.buyback_capped:
                execute_capped_buyback_and_repay(r, api_key, api_secret)
                continue
            r.buyback = execute_buyback(p, api_key, api_secret)
            # Per memory: buyback updates walletBalance but borrowAmount/LTV/IM stay
            # unless we explicitly call no-convert-repay.
            if r.buyback.ok and p.buyback_amt > 0:
                r.post_buyback_repay = submit_no_convert_repay(
                    api_key, api_secret, p.state.spec.asset,
                )

        print("\n--- Phase S: spot selldown ---")
        for p in plans:
            r = results_by_symbol[p.state.spec.symbol]
            r.selldown = execute_selldown(p, api_key, api_secret)

    failures = print_report(env_name, args.mode, list(results_by_symbol.values()))
    emit_flatten_chunk(args.max_notional_usdt, plans)
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
