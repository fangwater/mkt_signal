#!/usr/bin/env python3
"""Flatten Bitget UTA positions (FR arb cleanup).

Self-contained: no imports from other scripts in this repo.

Three-phase pipeline per symbol (Phase R removed; no dust convert):
  Phase U — USDT-FUTURES MARKET align/close
  Phase B — clear-mode only — cross-margin BUY (category=margin), which
            auto-borrows on demand AND auto-repays existing borrow on settlement
  Phase S — clear-mode only — cross-margin SELL for USDT (free>borrow case)

Note: Bitget UTA has no documented manual repay REST endpoint. Debt clearing
relies on Phase B's auto-repay via the BUY back, per user direction.

Modes:
  align (default) — net_qty = spot_net_balance + futures_position_coins = 0;
                    futures order is allowed to add/flip to match spot exposure
  clear           — close futures to 0 with reduceOnly; B or S to drain asset

Behavior:
  - CWD basename must match ^bitget_fr_ or ^bitget-intra-.
  - Auto-sources ./env.sh; BITGET_API_KEY/SECRET/PASSPHRASE — env.sh always wins.
  - If a delisted symbol has no cash instrument, futures-only actions remain available.
  - Dry-run by default; --execute required.

Usage:
  python3 scripts/flatten_bitget_pm.py --symbol BTCUSDT
  python3 scripts/flatten_bitget_pm.py --symbols BTCUSDT,ETHUSDT
  python3 scripts/flatten_bitget_pm.py --symbols BTCUSDT --mode clear --execute
  python3 scripts/flatten_bitget_pm.py --symbols BTCUSDT --mode clear --max-notional-usdt 200 --execute

Last stdout line (plan reached): FLATTEN_CHUNK {json}; capped=true means run another chunk.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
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
from typing import Any, Dict, List, Optional, Tuple


BITGET_BASE = os.environ.get("BITGET_API_BASE", "https://api.bitget.com").rstrip("/")

ENV_DIR_PATTERN = re.compile(r"^(bitget_fr_|bitget[-_]intra[-_])")
# Bitget repo scripts accept either passphrase env var name.
AUTHORITATIVE_KEYS = ("BITGET_API_KEY", "BITGET_API_SECRET", "BITGET_PASSPHRASE", "BITGET_API_PASSPHRASE")
ZERO = Decimal("0")
BUYBACK_QUOTE_BUFFER = Decimal("1.001")


@dataclass
class SymbolSpec:
    symbol: str           # BTCUSDT (used as-is for spot/margin & futures, distinguished by category)
    asset: str            # BTC
    spot_category: Optional[str]  # None after the exchange removes both cash instruments
    spot_qty_step: Decimal
    spot_min_qty: Decimal
    spot_quote_step: Decimal
    spot_min_amount: Decimal
    futures_qty_step: Decimal
    futures_min_qty: Decimal


@dataclass
class SymbolState:
    spec: SymbolSpec
    free: Decimal
    borrowed: Decimal
    interest: Decimal
    futures_position: Decimal  # signed base-coin qty
    mark_price: Decimal        # USDT per base coin, used for market buys


@dataclass
class SymbolPlan:
    state: SymbolState
    free_after: Decimal       # = free (no Phase R)
    net_qty: Decimal
    futures_side: Optional[str]
    futures_qty: Decimal
    futures_reduce_only: bool
    futures_skip_reason: Optional[str]
    buyback_amt: Decimal       # quote-coin amount for MARGIN market BUY
    buyback_skip_reason: Optional[str]
    selldown_amt: Decimal
    selldown_skip_reason: Optional[str]
    capped: bool = False                 # any leg reduced by --max-notional-usdt
    cap_note: Optional[str] = None


@dataclass
class PhaseOutcome:
    ok: Optional[bool] = None
    err: str = ""


@dataclass
class SymbolResult:
    plan: SymbolPlan
    futures: PhaseOutcome = field(default_factory=PhaseOutcome)
    buyback: PhaseOutcome = field(default_factory=PhaseOutcome)
    selldown: PhaseOutcome = field(default_factory=PhaseOutcome)


# -------------------- helpers --------------------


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


def step_from_precision(value, default="0.000001"):
    if value in (None, ""):
        return Decimal(default)
    try:
        precision = int(str(value))
    except (TypeError, ValueError):
        return Decimal(default)
    if precision < 0:
        return Decimal(default)
    return Decimal("1").scaleb(-precision)


def format_decimal(value):
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def http_request(url, *, method="GET", headers=None, data=None, timeout=15):
    req = urllib.request.Request(url, data=data, method=method.upper())
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.getcode(), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")
    except Exception as exc:  # noqa: BLE001
        return 0, str(exc)


def bitget_sign(api_secret, ts_ms, method, request_path_with_query, body):
    payload = f"{ts_ms}{method.upper()}{request_path_with_query}{body}"
    digest = hmac.new(api_secret.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


def bitget_private(method, path, api_key, api_secret, passphrase, *, query=None, body=None, timeout=15):
    method = method.upper()
    query_str = ""
    if query:
        query_str = urllib.parse.urlencode(sorted(query.items(), key=lambda kv: kv[0]))
    request_path = path
    if query_str:
        request_path = f"{path}?{query_str}"
    body_text = "" if (method == "GET" or body is None) else json.dumps(body, ensure_ascii=False, separators=(",", ":"))
    ts_ms = str(int(time.time() * 1000))
    sig = bitget_sign(api_secret, ts_ms, method, request_path, body_text)
    headers = {
        "ACCESS-KEY": api_key,
        "ACCESS-SIGN": sig,
        "ACCESS-TIMESTAMP": ts_ms,
        "ACCESS-PASSPHRASE": passphrase,
        "Content-Type": "application/json",
        "locale": "en-US",
    }
    url = f"{BITGET_BASE}{request_path}"
    return http_request(
        url, method=method, headers=headers,
        data=None if method == "GET" else body_text.encode("utf-8"),
        timeout=timeout,
    )


def bitget_ok(body: str) -> Tuple[bool, str]:
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        return False, "non-json"
    code = str(parsed.get("code", ""))
    if code in ("0", "00000"):
        return True, ""
    return False, f"code={code} msg={parsed.get('msg', '')}"


def check_env_safety() -> str:
    cwd_name = os.path.basename(os.path.normpath(os.getcwd()))
    if not ENV_DIR_PATTERN.match(cwd_name):
        sys.stderr.write(
            f"[ERROR] CWD basename must match ^bitget_fr_ or ^bitget-intra-, got {cwd_name!r} "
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


def load_credentials() -> Tuple[str, str, str]:
    k = os.environ.get("BITGET_API_KEY", "").strip()
    s = os.environ.get("BITGET_API_SECRET", "").strip()
    # accept either passphrase name
    p = (os.environ.get("BITGET_PASSPHRASE", "") or os.environ.get("BITGET_API_PASSPHRASE", "")).strip()
    if not k or not s or not p:
        sys.stderr.write(
            "[ERROR] missing BITGET_API_KEY / BITGET_API_SECRET / "
            "BITGET_PASSPHRASE (or BITGET_API_PASSPHRASE).\n"
        )
        sys.exit(2)
    return k, s, p


def normalize_symbol(raw: str) -> str:
    return re.sub(r"[^A-Za-z0-9]", "", raw or "").upper()


def parse_symbol_args(single_symbols: List[str], multi_symbols: List[str]) -> List[str]:
    out: List[str] = []
    seen = set()
    chunks = list(single_symbols or []) + list(multi_symbols or [])
    for chunk in chunks:
        for tok in re.split(r"[\s,]+", chunk.strip()):
            s = normalize_symbol(tok)
            if s and s not in seen:
                out.append(s)
                seen.add(s)
    if not out:
        sys.exit("[ERROR] provide at least one --symbol or --symbols value")
    return out


def split_usdt(symbol: str) -> str:
    if symbol.endswith("USDT"):
        return symbol[:-4]
    sys.exit(f"[ERROR] only USDT-quoted symbols supported, got {symbol!r}")


# -------------------- state fetch --------------------


def fetch_instruments(category: str, symbols: List[str]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    status, body = http_request(
        f"{BITGET_BASE}/api/v3/market/instruments?category={category}", timeout=15
    )
    if not (200 <= status < 300):
        sys.exit(f"[ERROR] instruments {category} status={status} body={body}")
    parsed = json.loads(body)
    if str(parsed.get("code", "")) not in ("0", "00000"):
        sys.exit(f"[ERROR] instruments {category}: {body}")
    rows = parsed.get("data", []) or []
    wanted = set(symbols)
    for item in rows:
        sym = str(item.get("symbol", "")).upper()
        if sym in wanted:
            out[sym] = item
    return out


def fetch_specs(symbols: List[str]) -> Dict[str, SymbolSpec]:
    margin = fetch_instruments("MARGIN", symbols)
    spot = fetch_instruments("SPOT", symbols)
    futures = fetch_instruments("USDT-FUTURES", symbols)
    out: Dict[str, SymbolSpec] = {}
    for sym in symbols:
        m = margin.get(sym, {})
        s = spot.get(sym, {})
        f = futures.get(sym, {})
        if not f:
            sys.exit(f"[ERROR] Bitget USDT-FUTURES instrument not found for {sym}")
        cash = m or s
        spot_category = "MARGIN" if m else ("SPOT" if s else None)
        if spot_category == "SPOT":
            print(f"[WARN] Bitget MARGIN instrument absent for {sym}; using SPOT for the cash leg")
        elif spot_category is None:
            print(
                f"[WARN] Bitget MARGIN/SPOT instruments absent for {sym}; "
                "cash-leg actions are unavailable, futures-only actions remain enabled"
            )
        out[sym] = SymbolSpec(
            symbol=sym,
            asset=split_usdt(sym),
            spot_category=spot_category,
            # Bitget instruments expose qty step under different keys depending on category;
            # try several common names.
            spot_qty_step=decimal_or(
                cash.get("quantityStep")
                or cash.get("quantityMultiplier")
                or cash.get("sizeStep")
                or cash.get("baseSizeStep"),
                str(step_from_precision(cash.get("quantityPrecision"), "0")),
            ),
            spot_min_qty=decimal_or(
                cash.get("minOrderQuantity")
                or cash.get("minOrderQty")
                or cash.get("minTradeNum")
                or cash.get("minQuantity"),
                "0",
            ),
            spot_quote_step=step_from_precision(cash.get("quotePrecision")),
            spot_min_amount=decimal_or(cash.get("minOrderAmount"), "0"),
            futures_qty_step=decimal_or(
                f.get("quantityStep")
                or f.get("quantityMultiplier")
                or f.get("sizeStep")
                or f.get("baseSizeStep"),
                str(step_from_precision(f.get("quantityPrecision"), "1")),
            ),
            futures_min_qty=decimal_or(
                f.get("minOrderQuantity")
                or f.get("minOrderQty")
                or f.get("minTradeNum")
                or f.get("minQuantity"),
                "0",
            ),
        )
    return out


def fetch_spot_marks(symbols: List[str]) -> Dict[str, Decimal]:
    wanted = set(symbols)
    marks: Dict[str, Decimal] = {}
    status, body = http_request(
        f"{BITGET_BASE}/api/v2/spot/market/tickers", timeout=15
    )
    if not (200 <= status < 300):
        sys.stderr.write(f"[WARN] spot tickers status={status} body={body}\n")
        return marks
    parsed = json.loads(body)
    if str(parsed.get("code", "")) not in ("0", "00000"):
        sys.stderr.write(f"[WARN] spot tickers: {body}\n")
        return marks
    for row in parsed.get("data", []) or []:
        if not isinstance(row, dict):
            continue
        sym = str(row.get("symbol", "")).upper()
        if sym not in wanted:
            continue
        price = (
            decimal_or(row.get("askPr"))
            or decimal_or(row.get("lastPr"))
            or decimal_or(row.get("bidPr"))
        )
        if price > 0:
            marks[sym] = price
    return marks


def _public_first_row(url: str) -> Optional[Dict[str, Any]]:
    status, body = http_request(url, timeout=15)
    if not (200 <= status < 300):
        return None
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        return None
    if str(parsed.get("code", "")) not in ("0", "00000"):
        return None
    data = parsed.get("data")
    if isinstance(data, list):
        data = data[0] if data else None
    return data if isinstance(data, dict) else None


def fetch_reference_price(symbol: str) -> Decimal:
    """Fresh public reference price: spot last price, else futures mark price.

    Exits non-zero if no finite positive price is available.
    """
    q = urllib.parse.quote(symbol)
    candidates: List[Tuple[str, Any]] = []
    row = _public_first_row(f"{BITGET_BASE}/api/v2/spot/market/tickers?symbol={q}")
    if row is not None:
        candidates.append(("spot lastPr", row.get("lastPr")))
    row = _public_first_row(
        f"{BITGET_BASE}/api/v2/mix/market/ticker?symbol={q}&productType=USDT-FUTURES"
    )
    if row is not None:
        candidates.append(("futures markPrice", row.get("markPrice")))
    for _label, raw in candidates:
        price = decimal_or(raw)
        if price.is_finite() and price > 0:
            return price
    sys.exit(
        f"[ERROR] no finite positive reference price for {symbol} "
        f"(tried spot last, futures mark: {candidates})"
    )


def fetch_assets(api_key, api_secret, passphrase) -> Dict[str, Tuple[Decimal, Decimal, Decimal]]:
    status, body = bitget_private(
        "GET", "/api/v3/account/assets", api_key, api_secret, passphrase,
    )
    if not (200 <= status < 300):
        sys.exit(f"[ERROR] /api/v3/account/assets status={status} body={body}")
    parsed = json.loads(body)
    if str(parsed.get("code", "")) not in ("0", "00000"):
        sys.exit(f"[ERROR] /api/v3/account/assets: {body}")
    data = parsed.get("data")
    if isinstance(data, dict):
        assets = data.get("assets", [])
    elif isinstance(data, list):
        assets = data
    else:
        assets = []
    out: Dict[str, Tuple[Decimal, Decimal, Decimal]] = {}
    for item in assets or []:
        if not isinstance(item, dict):
            continue
        coin = str(item.get("coin", "")).upper()
        if not coin:
            continue
        # Bitget UTA `available` is already the net coin amount available to
        # trade. It can be negative when the account borrowed that coin, so the
        # planner must not subtract debt from it again.
        avail_raw = item.get("available")
        if avail_raw in (None, ""):
            avail_raw = item.get("equity") if item.get("equity") not in (None, "") else item.get("balance")
        avail = decimal_or(avail_raw)

        borrow_raw = item.get("borrow")
        debt_raw = item.get("debts") if item.get("debts") not in (None, "") else item.get("debt")
        borrow = decimal_or(borrow_raw)
        debt_total = decimal_or(debt_raw)
        if borrow_raw not in (None, ""):
            borrowed = borrow
            interest = max(debt_total - borrow, ZERO) if debt_raw not in (None, "") else ZERO
        elif debt_raw not in (None, ""):
            borrowed = debt_total
            interest = ZERO
        else:
            borrowed = ZERO
            interest = ZERO
        out[coin] = (avail, borrowed, interest)
    return out


def fetch_positions(symbols: List[str], api_key, api_secret, passphrase) -> Dict[str, Decimal]:
    out: Dict[str, Decimal] = {s: ZERO for s in symbols}
    status, body = bitget_private(
        "GET", "/api/v3/position/current-position", api_key, api_secret, passphrase,
        query={"category": "USDT-FUTURES"},
    )
    if not (200 <= status < 300):
        sys.stderr.write(f"[WARN] current-position status={status} body={body}\n")
        return out
    parsed = json.loads(body)
    if str(parsed.get("code", "")) not in ("0", "00000"):
        sys.stderr.write(f"[WARN] current-position: {body}\n")
        return out
    data = parsed.get("data")
    if isinstance(data, dict):
        rows = data.get("positions") or data.get("list") or []
    else:
        rows = data if isinstance(data, list) else []
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        sym = str(row.get("symbol", "")).upper()
        if sym not in out:
            continue
        size = decimal_or(row.get("total") or row.get("size") or row.get("holdSize"))
        side = str(row.get("posSide") or row.get("holdSide") or row.get("side", "")).lower()
        if side in ("short", "sell"):
            out[sym] = -abs(size)
        elif side in ("long", "buy"):
            out[sym] = abs(size)
        else:
            out[sym] = size
    return out


# -------------------- planning --------------------


def plan_symbol(state: SymbolState, mode: str) -> SymbolPlan:
    spec = state.spec
    free = state.free
    borrowed = state.borrowed
    interest = state.interest
    pos = state.futures_position
    # Bitget UTA spot balance is already net of debt. Do not subtract debt again.
    free_after = free
    net_qty = free_after + pos

    futures_side: Optional[str] = None
    futures_qty = ZERO
    futures_reduce_only = mode == "clear"
    futures_skip: Optional[str] = None
    buyback_amt = ZERO
    buyback_skip: Optional[str] = None
    selldown_amt = ZERO
    selldown_skip: Optional[str] = None

    if mode == "align":
        delta = -net_qty
    else:
        delta = -pos

    if delta == 0:
        futures_skip = "no futures action needed (target delta is zero)"
    else:
        futures_side = "buy" if delta > 0 else "sell"
        target = abs(delta)
        futures_qty = floor_to_step(target, spec.futures_qty_step)
        if futures_qty <= 0:
            futures_skip = (
                f"target {format_decimal(target)} floors to 0 with step "
                f"{format_decimal(spec.futures_qty_step)}"
            )
            futures_qty = ZERO
            futures_side = None
        elif futures_qty < spec.futures_min_qty:
            futures_skip = (
                f"qty {format_decimal(futures_qty)} < min "
                f"{format_decimal(spec.futures_min_qty)}: dust below threshold"
            )
            futures_qty = ZERO
            futures_side = None
        elif futures_reduce_only and futures_side == "sell" and pos <= 0:
            futures_skip = f"reduceOnly sell needs pos>0, have {format_decimal(pos)}"
            futures_qty = ZERO
            futures_side = None
        elif futures_reduce_only and futures_side == "buy" and pos >= 0:
            futures_skip = f"reduceOnly buy needs pos<0, have {format_decimal(pos)}"
            futures_qty = ZERO
            futures_side = None

    # Align can either add/flip or partially close the existing futures leg.
    # Mark the latter reduce-only so Bitget applies close-order risk handling.
    if (
        not futures_reduce_only
        and futures_side == "buy"
        and pos < 0
        and futures_qty > 0
        and futures_qty <= -pos
    ):
        futures_reduce_only = True
    elif (
        not futures_reduce_only
        and futures_side == "sell"
        and pos > 0
        and futures_qty > 0
        and futures_qty <= pos
    ):
        futures_reduce_only = True

    if mode == "clear":
        # Negative spot net means BUY is needed to extinguish borrow (auto-repay).
        # For Bitget UTA Spot/Margin market buys, qty is quote coin (USDT),
        # while market sells and futures orders use base-coin qty.
        if free_after < 0:
            owed = -free_after
            if spec.spot_category is None:
                buyback_skip = (
                    "MARGIN/SPOT instrument unavailable; cannot buy back cash debt "
                    f"(owed_base={format_decimal(owed)})"
                )
            elif state.mark_price <= 0:
                buyback_skip = (
                    "missing spot mark price for quote-sized buyback "
                    f"(owed_base={format_decimal(owed)})"
                )
            else:
                quote_needed = owed * state.mark_price * BUYBACK_QUOTE_BUFFER
                buyback_amt = ceil_to_step(quote_needed, spec.spot_quote_step)
                if buyback_amt < spec.spot_min_amount:
                    buyback_amt = spec.spot_min_amount
        elif free_after > 0:
            sell_target = free_after
            if spec.spot_category is None:
                selldown_skip = (
                    "MARGIN/SPOT instrument unavailable; cannot sell cash balance "
                    f"(spot_net={format_decimal(sell_target)})"
                )
            else:
                selldown_amt = floor_to_step(sell_target, spec.spot_qty_step)
                if selldown_amt < spec.spot_min_qty:
                    selldown_skip = (
                        f"selldown qty {format_decimal(selldown_amt)} < min "
                        f"{format_decimal(spec.spot_min_qty)} "
                        f"(spot_net={format_decimal(sell_target)})"
                    )
                    selldown_amt = ZERO
                elif state.mark_price <= 0:
                    selldown_skip = (
                        "missing spot mark price for min-notional check "
                        f"(spot_net={format_decimal(sell_target)})"
                    )
                    selldown_amt = ZERO
                elif selldown_amt * state.mark_price < spec.spot_min_amount:
                    selldown_skip = (
                        f"selldown notional {format_decimal(selldown_amt * state.mark_price)} < min "
                        f"{format_decimal(spec.spot_min_amount)} "
                        f"(spot_net={format_decimal(sell_target)})"
                    )
                    selldown_amt = ZERO

    return SymbolPlan(
        state=state,
        free_after=free_after,
        net_qty=net_qty,
        futures_side=futures_side,
        futures_qty=futures_qty,
        futures_reduce_only=futures_reduce_only,
        futures_skip_reason=futures_skip,
        buyback_amt=buyback_amt,
        buyback_skip_reason=buyback_skip,
        selldown_amt=selldown_amt,
        selldown_skip_reason=selldown_skip,
    )


def cap_leg(amount: Decimal, cap: Decimal, step: Decimal, minimum: Decimal) -> Decimal:
    """Cap one order amount: floor(cap) to step, raise to `minimum` if below,
    but never exceed the uncapped `amount`."""
    capped = floor_to_step(cap, step)
    if capped < minimum:
        capped = minimum
    capped = min(capped, amount)
    # A remainder too small to be ordered later is taken in this chunk instead.
    if amount - capped < max(minimum, step):
        return amount
    return capped


def apply_notional_cap(plan: SymbolPlan, max_notional_usdt: Decimal, ref_price: Decimal) -> SymbolPlan:
    """Limit every order-placing leg to ~max_notional_usdt (cap_base = max/ref_price).

    Only legs that would actually place an order are touched, so dust skips are
    preserved. Bitget USDT-FUTURES qty is already in base coin (no contract size).
    """
    spec = plan.state.spec
    mark = plan.state.mark_price
    cap_base = max_notional_usdt / ref_price
    notes: List[str] = []

    if plan.futures_qty > 0 and plan.futures_side and not plan.futures_skip_reason:
        new_qty = cap_leg(plan.futures_qty, cap_base, spec.futures_qty_step, spec.futures_min_qty)
        if new_qty < plan.futures_qty:
            notes.append(f"futures {format_decimal(plan.futures_qty)}->{format_decimal(new_qty)}")
            plan.futures_qty = new_qty
            plan.capped = True

    if plan.buyback_amt > 0 and not plan.buyback_skip_reason and mark > 0:
        # Market BUY qty is quote coin: convert the base cap at the same price
        # the uncapped buyback used.
        new_amt = cap_leg(plan.buyback_amt, cap_base * mark, spec.spot_quote_step, spec.spot_min_amount)
        if new_amt < plan.buyback_amt:
            notes.append(f"buyback_quote {format_decimal(plan.buyback_amt)}->{format_decimal(new_amt)}")
            plan.buyback_amt = new_amt
            plan.capped = True

    if plan.selldown_amt > 0 and not plan.selldown_skip_reason and mark > 0:
        min_base = spec.spot_min_qty
        if spec.spot_min_amount > 0:
            min_base = max(min_base, ceil_to_step(spec.spot_min_amount / mark, spec.spot_qty_step))
        new_amt = cap_leg(plan.selldown_amt, cap_base, spec.spot_qty_step, min_base)
        if new_amt < plan.selldown_amt:
            notes.append(f"selldown {format_decimal(plan.selldown_amt)}->{format_decimal(new_amt)}")
            plan.selldown_amt = new_amt
            plan.capped = True

    plan.cap_note = (
        f"max_notional={format_decimal(max_notional_usdt)} ref_price={format_decimal(ref_price)} "
        f"cap_base={format_decimal(floor_to_step(cap_base, Decimal("0.00000001")))} "
        + (f"capped[{', '.join(notes)}]" if notes else "uncapped")
    )
    return plan


# -------------------- printing --------------------


def print_plan(env_name, mode, plans: List[SymbolPlan], execute: bool) -> None:
    print(f"[info] env={env_name} mode={mode} execute={execute}")
    print()
    header = (
        f"{'Symbol':<12} {'Asset':<6} {'SpotNet':>14} {'Borrowed':>14} {'Interest':>10} "
        f"{'Pos':>14} {'Net':>12} {'Fut Side':>9} {'Fut Qty':>14} "
        f"{'Fut RO':>6} {'BuyQuote':>12} {'Selldown':>12} Notes"
    )
    print(header)
    print("-" * len(header))
    for p in plans:
        s = p.state
        notes = []
        if p.futures_skip_reason:
            notes.append(f"futures_skip: {p.futures_skip_reason}")
        if p.buyback_skip_reason:
            notes.append(f"buyback_skip: {p.buyback_skip_reason}")
        if p.selldown_skip_reason:
            notes.append(f"selldown_skip: {p.selldown_skip_reason}")
        if mode != "clear" and s.borrowed > 0:
            notes.append(f"borrowed={format_decimal(s.borrowed)} (metadata; SpotNet already includes it)")
        if p.cap_note:
            notes.append(f"cap: {p.cap_note}")
        print(
            f"{s.spec.symbol:<12} {s.spec.asset:<6} "
            f"{format_decimal(s.free):>14} "
            f"{format_decimal(s.borrowed):>14} "
            f"{format_decimal(s.interest):>10} "
            f"{format_decimal(s.futures_position):>14} "
            f"{format_decimal(p.net_qty):>12} "
            f"{(p.futures_side or '-'):>9} "
            f"{format_decimal(p.futures_qty):>14} "
            f"{str(p.futures_reduce_only).lower():>6} "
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
        f"{'Symbol':<12} {'Futures':>8} {'Buyback':>8} {'Selldown':>8} Details"
    )
    print(header)
    print("-" * len(header))
    failures = 0
    for r in results:
        details = []
        for label, outcome in (
            ("futures", r.futures),
            ("buyback", r.buyback),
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
            f"{tag(r.futures):>8} {tag(r.buyback):>8} {tag(r.selldown):>8} "
            f"{'; '.join(details)}"
        )
    print("-" * len(header))
    return failures


def print_chunk_line(
    max_notional_usdt: Optional[Decimal],
    plans: List[SymbolPlan],
    ref_prices: Dict[str, Decimal],
) -> None:
    """Machine-readable last stdout line for the delist_risk_server chunk loop."""
    symbols_out: Dict[str, Dict[str, Any]] = {}
    for p in plans:
        sym = p.state.spec.symbol
        price = ref_prices.get(sym)
        symbols_out[sym] = {
            "price": float(price) if price is not None else None,
            "capped": bool(p.capped),
        }
    payload = {
        "max_notional_usdt": float(max_notional_usdt) if max_notional_usdt is not None else None,
        "capped": any(v["capped"] for v in symbols_out.values()),
        "symbols": symbols_out,
    }
    print("FLATTEN_CHUNK " + json.dumps(payload, separators=(",", ":")), flush=True)


# -------------------- execution --------------------


def execute_futures(plan: SymbolPlan, api_key, api_secret, passphrase) -> PhaseOutcome:
    if plan.futures_skip_reason or plan.futures_qty <= 0 or not plan.futures_side:
        return PhaseOutcome(ok=None)
    sym = plan.state.spec.symbol
    qty = format_decimal(plan.futures_qty)
    body = {
        "category": "USDT-FUTURES",
        "symbol": sym,
        "side": plan.futures_side,
        "orderType": "market",
        "qty": qty,
        "clientOid": f"frflat-{int(time.time() * 1000)}",
    }
    if plan.futures_reduce_only:
        body["reduceOnly"] = "YES"
    print(f"\n[futures] {sym} {plan.futures_side} qty={qty} reduceOnly={str(plan.futures_reduce_only).lower()}")
    status, resp = bitget_private(
        "POST", "/api/v3/trade/place-order", api_key, api_secret, passphrase, body=body,
    )
    ok_http = 200 <= status < 300
    ok_ret, brief = bitget_ok(resp)
    ok = ok_http and ok_ret
    print(f"  [{'OK' if ok else 'ERR'}] status={status} {brief}")
    print(f"  {resp}")
    return PhaseOutcome(ok=ok, err="" if ok else f"status={status} {brief}"[:200])


def execute_buyback(plan: SymbolPlan, api_key, api_secret, passphrase) -> PhaseOutcome:
    if plan.buyback_skip_reason or plan.buyback_amt <= 0 or plan.state.spec.spot_category is None:
        return PhaseOutcome(ok=None)
    sym = plan.state.spec.symbol
    qty = format_decimal(plan.buyback_amt)
    body = {
        "category": plan.state.spec.spot_category,
        "symbol": sym,
        "side": "buy",
        "orderType": "market",
        "qty": qty,
        "clientOid": f"frbuy-{int(time.time() * 1000)}",
    }
    print(
        f"\n[buyback] {sym} buy quote_qty={qty} "
        f"category={plan.state.spec.spot_category}"
        + (" (auto-repay)" if plan.state.spec.spot_category == "MARGIN" else "")
    )
    status, resp = bitget_private(
        "POST", "/api/v3/trade/place-order", api_key, api_secret, passphrase, body=body,
    )
    ok_http = 200 <= status < 300
    ok_ret, brief = bitget_ok(resp)
    ok = ok_http and ok_ret
    print(f"  [{'OK' if ok else 'ERR'}] status={status} {brief}")
    print(f"  {resp}")
    return PhaseOutcome(ok=ok, err="" if ok else f"status={status} {brief}"[:200])


def execute_selldown(plan: SymbolPlan, api_key, api_secret, passphrase) -> PhaseOutcome:
    if plan.selldown_skip_reason or plan.selldown_amt <= 0 or plan.state.spec.spot_category is None:
        return PhaseOutcome(ok=None)
    sym = plan.state.spec.symbol
    qty = format_decimal(plan.selldown_amt)
    body = {
        "category": plan.state.spec.spot_category,
        "symbol": sym,
        "side": "sell",
        "orderType": "market",
        "qty": qty,
        "clientOid": f"frsell-{int(time.time() * 1000)}",
    }
    print(f"\n[selldown] {sym} sell qty={qty} category={plan.state.spec.spot_category}")
    status, resp = bitget_private(
        "POST", "/api/v3/trade/place-order", api_key, api_secret, passphrase, body=body,
    )
    ok_http = 200 <= status < 300
    ok_ret, brief = bitget_ok(resp)
    ok = ok_http and ok_ret
    print(f"  [{'OK' if ok else 'ERR'}] status={status} {brief}")
    print(f"  {resp}")
    return PhaseOutcome(ok=ok, err="" if ok else f"status={status} {brief}"[:200])


# -------------------- main --------------------


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Flatten Bitget UTA positions (no Phase R; futures close + buyback/selldown)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--symbol", action="append", default=[],
                        help="Single symbol filter; repeatable, e.g. --symbol BTCUSDT --symbol ETHUSDT")
    parser.add_argument("--symbols", action="append", default=[],
                        help="Comma/space-separated symbol list (BTCUSDT,...); USDT-quoted only")
    parser.add_argument("--mode", choices=["align", "clear"], default="align")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--max-notional-usdt", type=parse_positive_decimal, default=None,
                        help="clear mode only: cap each order to ~this USDT notional "
                             "(progressive chunks; see FLATTEN_CHUNK last stdout line)")
    args = parser.parse_args()
    if args.max_notional_usdt is not None and args.mode != "clear":
        parser.error("--max-notional-usdt is only allowed with --mode clear")
    return args


def parse_positive_decimal(raw: str) -> Decimal:
    try:
        value = Decimal(str(raw))
    except (InvalidOperation, ValueError):
        raise argparse.ArgumentTypeError(f"invalid decimal: {raw!r}")
    if not value.is_finite() or value <= 0:
        raise argparse.ArgumentTypeError(f"must be a finite value > 0, got {raw!r}")
    return value


def main() -> None:
    args = parse_args()
    env_name = check_env_safety()
    auto_source_env_sh()
    api_key, api_secret, passphrase = load_credentials()
    symbols = parse_symbol_args(args.symbol, args.symbols)

    specs = fetch_specs(symbols)
    marks = fetch_spot_marks(symbols)
    balances = fetch_assets(api_key, api_secret, passphrase)
    positions = fetch_positions(symbols, api_key, api_secret, passphrase)
    max_notional = args.max_notional_usdt
    ref_prices: Dict[str, Decimal] = {}
    if max_notional is not None:
        ref_prices = {sym: fetch_reference_price(sym) for sym in symbols}

    plans: List[SymbolPlan] = []
    for sym in symbols:
        spec = specs[sym]
        free, borrowed, interest = balances.get(spec.asset, (ZERO, ZERO, ZERO))
        pos = positions.get(sym, ZERO)
        state = SymbolState(
            spec=spec, free=free, borrowed=borrowed, interest=interest,
            futures_position=pos, mark_price=marks.get(sym, ZERO),
        )
        plan = plan_symbol(state, args.mode)
        if max_notional is not None:
            plan = apply_notional_cap(plan, max_notional, ref_prices[sym])
        plans.append(plan)

    print_plan(env_name, args.mode, plans, args.execute)
    if not args.execute:
        print("\nDry-run. Pass --execute to actually run.")
        print_chunk_line(max_notional, plans, ref_prices)
        return

    print("\n" + "=" * 60)
    print("EXECUTING")
    print("=" * 60)

    results_by_symbol: Dict[str, SymbolResult] = {
        p.state.spec.symbol: SymbolResult(plan=p) for p in plans
    }

    print("\n--- Phase U: futures align/close ---")
    for p in plans:
        r = results_by_symbol[p.state.spec.symbol]
        r.futures = execute_futures(p, api_key, api_secret, passphrase)

    if args.mode == "clear":
        print("\n--- Phase B: cross-margin buyback (category=margin, auto-repay) ---")
        for p in plans:
            r = results_by_symbol[p.state.spec.symbol]
            r.buyback = execute_buyback(p, api_key, api_secret, passphrase)

        print("\n--- Phase S: cross-margin selldown ---")
        for p in plans:
            r = results_by_symbol[p.state.spec.symbol]
            r.selldown = execute_selldown(p, api_key, api_secret, passphrase)

    failures = print_report(env_name, args.mode, list(results_by_symbol.values()))
    print_chunk_line(max_notional, plans, ref_prices)
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
