"""Read only the local Viz snapshot, trader event counters and forwarded HTTP services on sh_dev."""
import asyncio
import json
from pathlib import Path
import sys
import time
import tomllib
from urllib.error import HTTPError
from urllib.request import ProxyHandler, build_opener

import websockets


def get(port, path):
    with build_opener(ProxyHandler({})).open(f"http://127.0.0.1:{port}{path}", timeout=3) as r:
        return json.load(r)


def log_state(cursor):
    # Resume even on a quiet session. A replacement runtime invalidates old receipts.
    with Path("logs/trader.log").open("rb") as f:
        stat = Path(f.name).stat()
        if cursor.get("inode") != stat.st_ino or cursor["offset"] > stat.st_size:
            cursor = {"inode": stat.st_ino, "offset": max(0, stat.st_size - 4_194_304)}
        f.seek(cursor["offset"])
        while line := f.readline():
            if not line.endswith(b"\n"):
                break
            cursor["offset"] = f.tell()
            if b'manager_plan_transport_error' in line:
                cursor["transport"] = False
            if b'Manager target subscription connected:' in line:
                cursor["transport"] = True
            if not line.startswith(b"{"):
                continue
            try:
                row = json.loads(line)
            except (ValueError, UnicodeError):
                continue
            kind = row.get("type")
            if kind == "runtime_start":
                # The counter's trading day outlives restarts that cannot log in.
                day = {k: v for k, v in cursor.items() if k == "trading_day"}
                cursor = {"inode": stat.st_ino, "offset": f.tell(), **day}
            elif kind == "trader_bootstrap_step" and row.get("stage") == "login" and row.get("trading_day"):
                cursor["trading_day"] = row["trading_day"]
            elif kind == "exec_target_accepted":
                cursor["revision"] = row["target"]["target_revision"]
            elif kind == "md_latency" and row["ticks"] > 0:
                cursor["tick_window"] = f.tell()
    return cursor


async def observe():
    config, cursor = json.load(sys.stdin)
    result = {"issues": {}}
    issues = result["issues"]
    trade = tomllib.loads(Path("config/trade.toml").read_text())
    if trade["position_target_ingress"]["source_id"] != config["source"]:
        raise ValueError("wrong deployment")
    md = tomllib.loads(Path("config/md.toml").read_text())
    if md.get("shfe_dominant_url"):
        issues["baseline"] = "执行端重新依赖主力查询"
    try:
        result["cursor"] = log_state(cursor)
    except (OSError, ValueError, KeyError):
        issues["log"] = "交易日志不可读"
    try:
        async with websockets.connect(f"ws://127.0.0.1:{config['viz_port']}/ws",
                                      open_timeout=3, close_timeout=1) as ws:
            frame = json.loads(await asyncio.wait_for(ws.recv(), 3))
        if frame["source_id"] != config["viz_source"] or frame.get("error"):
            raise ValueError("wrong or unavailable Viz source")
        entry = frame["entry"]
        now = time.time()
        if not -3 <= now - int(entry["observed_us"]) / 1e6 <= 10:
            raise ValueError("stale Viz frame")
        result["ready"] = all(entry[k] for k in ("connected", "ready", "can_trade", "position_ready"))
        account = entry.get("account") or {}
        result["fresh"] = -3 <= now - (account.get("observed_us") or 0) / 1e6 <= 30
        if result["ready"]:
            positions = {}
            for row in entry["positions"]:
                market = row["venue"] + ":" + row["symbol"]
                lots = row["position"]["today"] + row["position"]["yesterday"]
                positions[market] = positions.get(market, 0) + {"buy": 1, "sell": -1}[row["side"]] * lots
            result["positions"] = positions
    except Exception:
        issues["viz"] = "执行端 Viz 快照异常或过期"
    try:
        if not get(config["dominant_port"], "/api/v1/dominant")["products"]:
            raise ValueError("empty list")
    except Exception:
        issues["dominant"] = "主力查询或反向隧道异常"
    try:
        get(config["manager_port"], "/api/health")
    except HTTPError as exc:
        # A protected endpoint challenges an anonymous caller on a healthy tunnel.
        if exc.code != 401:
            issues["manager"] = "Manager 服务或反向隧道异常"
    except Exception:
        issues["manager"] = "Manager 服务或反向隧道异常"
    print(json.dumps(result))


if __name__ == "__main__":
    asyncio.run(observe())
