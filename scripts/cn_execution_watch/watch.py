"""Compare the Manager plan with the execution snapshot during each product's sessions."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import time
import tomllib
from urllib.request import ProxyHandler, build_opener

BASE = Path(__file__).resolve().parents[1]
STATE = BASE / "data/watch.json"
CST = timezone(timedelta(hours=8))


def private_values(path, names):
    values = {}
    for line in Path(path).expanduser().read_text().splitlines():
        key, _, value = line.removeprefix("export ").partition("=")
        if key in names:
            values[key] = shlex.split(value)[0]
    return values


def plan(cfg):
    import psycopg
    key = "CN_FUTURES_CTA_DATABASE_URL"
    dsn = private_values(cfg["manager_env"], {key})[key]
    with psycopg.connect(dsn, options="-c default_transaction_read_only=on -c statement_timeout=3000",
                         connect_timeout=4) as conn:
        row = conn.execute("SELECT state->'target_revision',state->'targets' "
                           "FROM cta_native_netting_portfolios WHERE source_id=%s",
                           (cfg["source"],)).fetchone()
    revision, targets = row
    totals = {}
    for group in targets.values():
        for market, lots in group.items():
            totals[market] = totals.get(market, 0) + lots
    return revision, totals


def sessions(cfg, now):
    def read(path):
        url = f"http://127.0.0.1:{cfg['cta_port']}/{path}"
        with build_opener(ProxyHandler({})).open(url, timeout=3) as r:
            return json.load(r)
    state, products = read("state"), read("api/products")
    rows = {state["symbol"]: state, **state["products"]}
    active = set()
    for p in products["products"]:
        if not p["enabled"]:
            continue
        row = rows[p["symbol"]]
        if row["manager_publication"]["source_id"] != cfg["source"] or abs(now - row["updated_us"] / 1e6) > 60:
            raise ValueError("wrong or stale session source")
        if row["phase"] != "market_closed":
            active.add(p["symbol"])
    return active


def note_trading_day(state, day, now):
    """Keep the counter's trading day and the evening on which it was first seen."""
    if day and day != state.get("trading_day", {}).get("day"):
        seen = datetime.fromtimestamp(now, CST) - timedelta(hours=6)
        state["trading_day"] = {"day": day, "seen": seen.strftime("%Y%m%d")}


def holiday(state, now):
    """Whether the counter's trading day proves that no session is running.

    The counter moves to the next trading day on the preceding evening, so a
    skipped weekday is a holiday and the evening before it has no night session.
    A missing or outdated trading day proves nothing.
    """
    known = state.get("trading_day")
    if not known:
        return False
    day = datetime.strptime(known["day"], "%Y%m%d").date()
    clock = datetime.fromtimestamp(now, CST)
    if 6 <= clock.hour < 18:
        return clock.date() < day
    # Minutes after midnight continue the previous evening.
    evening = (clock - timedelta(hours=6)).date()
    following = evening + timedelta(days=1)
    while following.weekday() > 4:
        following += timedelta(days=1)
    return evening < day and (following < day or known["seen"] < evening.strftime("%Y%m%d"))


def snapshot(cfg, cursor):
    # No database or notification credentials cross the SSH connection.
    public = {key: cfg[key] for key in ("source", "viz_source", "viz_port", "manager_port", "dominant_port")}
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", cfg["environment"]):
        raise ValueError("invalid environment")
    proc = subprocess.run(["ssh", "-oBatchMode=yes", "-oConnectTimeout=5", cfg["host"],
                           f"cd ~/{cfg['environment']} && /usr/bin/python3 scripts/observe.py"],
                          input=json.dumps([public, cursor]), capture_output=True, text=True,
                          timeout=18, check=True)
    return json.loads(proc.stdout)


def evaluate(remote, target, active, state, now):
    issues = remote["issues"].copy()
    cursor = remote.get("cursor", {})
    previous = state.get("cursor", {})
    if cursor:
        state["cursor"] = cursor
    if cursor.get("transport") is False:
        issues["subscription"] = "Manager 目标订阅中断"
    if not active:
        state.pop("ticks_since", None)
        return issues
    if not remote.get("ready") or not remote.get("fresh"):
        issues["ready"] = "交易时段账户或行情未就绪"
    if target is None:
        return issues
    revision, targets = target
    if cursor.get("revision") != revision:
        issues["revision"] = f"最新目标 {revision} 尚未被执行端接收"
    positions = remote.get("positions")
    if positions is None:
        return issues
    expect_ticks = False
    for market in targets.keys() | positions.keys():
        product = re.sub(r"\d+$", "", market.split(":")[1]).upper()
        if product not in active:
            continue
        wanted, actual = targets.get(market, 0), positions.get(market, 0)
        by_hand = market in cursor.get("manual_closes", []) and wanted * actual >= 0 and abs(actual) < abs(wanted)
        if wanted != actual and not by_hand:
            issues["position/" + market] = f"{market} 目标 {wanted:+d} 手，持仓 {actual:+d} 手"
        expect_ticks |= bool(wanted or actual)
    if not expect_ticks:
        state.pop("ticks_since", None)
    elif cursor.get("tick_window") != previous.get("tick_window"):
        state["ticks_since"] = now
    elif now - state.setdefault("ticks_since", now) >= 100:
        issues["ticks"] = "交易时段未收到新的执行行情统计"
    return issues


def collect(cfg, state, now):
    issues = {}
    try:
        active = sessions(cfg, now)
    except Exception:
        active = None
        issues["cta"] = "策略交易时段状态不可用"
    try:
        target = plan(cfg)
    except Exception:
        target = None
        issues["plan"] = "无法读取 Manager 目标"
    try:
        remote = snapshot(cfg, state.get("cursor", {}))
        note_trading_day(state, remote.get("cursor", {}).get("trading_day"), now)
        if holiday(state, now):
            active = set()
        issues.update(evaluate(remote, target, active, state, now))
    except Exception:
        issues["remote"] = "无法读取执行主机状态"
    return issues, active, target


def notify(cfg, message):
    env = private_values(cfg["notification_env"],
                         {"CN_FUTURES_DB_DINGTALK_WEBHOOK_URL", "CN_FUTURES_DB_DINGTALK_SECRET"})
    if not env.get("CN_FUTURES_DB_DINGTALK_WEBHOOK_URL"):
        raise ValueError("missing notification endpoint")
    subprocess.run([cfg["sender"]], input=message.encode(), env=env, timeout=15,
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def deliverable(issues, active, now, closed=False):
    """Drop Viz alerts while the counter reinitializes between sessions.

    Reporting resumes 15 minutes before the 09:00 and 21:00 opens and stays on
    through the day breaks. An unknown session state never mutes anything, a
    holiday known from the counter (closed) mutes Viz all day.
    """
    clock = datetime.fromtimestamp(now, CST)
    minute = clock.hour * 60 + clock.minute
    watched = clock.weekday() < 5 and (525 <= minute < 915 or 1245 <= minute < 1265)
    if not closed and (active is None or active or watched):
        return issues
    return {key: text for key, text in issues.items() if key != "viz"}


def advance(state, issues, now, send):
    pending = state.setdefault("pending", {})
    for key in list(pending):
        if key not in issues:
            del pending[key]
    due = []
    for key, text in sorted(issues.items()):
        record = pending.setdefault(key, {"since": now})
        grace = 30 if key == "ticks" else 60
        if now - record["since"] >= grace and now >= record.get("retry", 0):
            due.append((key, text))
    if not due:
        return
    try:
        send([text for _, text in due])
    except (OSError, ValueError, subprocess.SubprocessError):
        print("Notification failed, retry in 60 seconds", flush=True)
        retry = 60
    else:
        retry = 1800
    for key, _ in due:
        pending[key]["retry"] = now + retry


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true", help="run continuously and deliver alerts")
    args = parser.parse_args()
    os.umask(0o077)
    cfg = tomllib.loads((BASE / "config/watch.toml").read_text())
    state = json.loads(STATE.read_text()) if STATE.exists() else {}
    while True:
        now = int(time.time())
        issues, active, target = collect(cfg, state, now)
        stamp = datetime.fromtimestamp(now, CST).strftime("%Y-%m-%d %H:%M:%S")
        status = {"time": stamp, "active": len(active) if active is not None else None,
                  "revision": target[0] if target else None, "issues": issues}
        if not args.execute:
            print(json.dumps(status, ensure_ascii=False))
            return int(bool(issues))
        if issues != state.get("status", {}).get("issues") or now >= state.get("next_log", 0):
            print(json.dumps(status, ensure_ascii=False), flush=True)
            state["next_log"] = now + 300
        state["status"] = status
        prefix = f"【国内期货执行告警】{cfg['environment']} 北京时间 {stamp}\n"
        advance(state, deliverable(issues, active, now, holiday(state, now)), now,
                lambda rows: notify(cfg, prefix + "\n".join(rows)))
        temp = STATE.with_suffix(".tmp")
        temp.write_text(json.dumps(state, ensure_ascii=False))
        temp.replace(STATE)
        time.sleep(max(1, now + 15 - time.time()))


if __name__ == "__main__":
    raise SystemExit(main())
