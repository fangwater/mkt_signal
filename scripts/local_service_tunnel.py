#!/usr/bin/env python3
"""Persistent reverse SSH TCP tunnels, with one PM2-supervised connection per service.

systemd user services run with oom_score_adj 200, so the kernel kills these small SSH
processes before the large jobs that exhaust the host. PM2 started from a login shell uses 0.
"""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import time
import tomllib

BASE = Path(__file__).resolve().parent.parent


def config():
    cfg = tomllib.loads((BASE / "config/tunnel.toml").read_text())
    if set(cfg) != {"ssh_config", "peer_alias", "forwards"}:
        raise RuntimeError("expected ssh_config, peer_alias and named forwards")
    ssh_config = Path(cfg["ssh_config"])
    if not ssh_config.is_absolute() or not ssh_config.is_file():
        raise RuntimeError("private SSH config is missing")
    if ssh_config.stat().st_mode & 0o077:
        raise RuntimeError("private SSH config must not be group/world accessible")
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", cfg["peer_alias"]):
        raise RuntimeError("invalid SSH peer alias")
    ports, names = set(), set()
    if not cfg.get("forwards"):
        raise RuntimeError("at least one explicit TCP forward is required")
    for forward in cfg["forwards"]:
        if set(forward) != {"name", "local_host", "local_port", "remote_port"}:
            raise RuntimeError("each forward needs name, local_host, local_port and remote_port")
        name = forward["name"]
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,31}", name) or name in names:
            raise RuntimeError("service names must be unique lower-case names, at most 32 characters")
        host = ipaddress.IPv4Address(forward["local_host"])
        if not (host.is_private or host.is_loopback) or host.is_unspecified or host.is_multicast:
            raise RuntimeError("local_host must be an explicit private or loopback IPv4 address")
        for key in ("local_port", "remote_port"):
            if type(forward[key]) is not int or not 1024 <= forward[key] <= 65535:
                raise RuntimeError("forward ports must be integers in 1024..65535")
        if forward["remote_port"] in ports:
            raise RuntimeError("remote listen ports must be unique")
        ports.add(forward["remote_port"])
        names.add(name)
    return cfg


def select(cfg, name):
    if name is None:
        return cfg["forwards"]
    forwards = [f for f in cfg["forwards"] if f["name"] == name]
    if not forwards:
        raise RuntimeError("service is not in this environment's forward list")
    return forwards


def app(name):
    return f"{BASE.name}-{name}"


def pm2(*args):
    # PM2 stores the caller's environment in its dump. Pass only what it needs.
    env = {k: os.environ[k] for k in ("HOME", "USER", "PATH", "PM2_HOME") if k in os.environ}
    return subprocess.run(["pm2", *args], env=env, check=True, capture_output=True, text=True).stdout


def properties(name):
    listing = pm2("jlist")
    for row in json.loads(listing[listing.index("["):]):
        if row["name"] != app(name):
            continue
        state = row["pm2_env"]
        if Path(state["pm_cwd"]).resolve() != BASE:
            raise RuntimeError("the PM2 name belongs to another environment")
        pid = row.get("pid") or 0
        try:
            oom = int(Path(f"/proc/{pid}/oom_score_adj").read_text()) if pid else None
        except FileNotFoundError:
            oom = None
        return {"status": state["status"], "pid": pid,
                "restarts": state["restart_time"], "oom_score_adj": oom}
    return {"status": "absent", "pid": 0, "restarts": 0, "oom_score_adj": None}


def start(name):
    status = properties(name)["status"]
    if status == "online":
        return
    if status != "absent":
        pm2("delete", app(name))
    (BASE / "logs").mkdir(mode=0o700, exist_ok=True)
    log = str(BASE / f"logs/{name}.log")
    # The default restart limit would leave a tunnel down after a long outage.
    pm2("start", str(BASE / "scripts/local_service_tunnel.sh"), "--name", app(name),
        "--interpreter", "none", "--cwd", str(BASE), "--restart-delay", "5000",
        "--max-restarts", "1000000000", "--output", log, "--error", log,
        "--", "run", "--service", name)


def stop(name):
    if properties(name)["status"] != "absent":
        pm2("delete", app(name))


def ssh_args(cfg, forward):
    destination = f"127.0.0.1:{forward['remote_port']}:{forward['local_host']}:{forward['local_port']}"
    return ["/usr/bin/ssh", "-F", cfg["ssh_config"], "-N", "-T",
            "-o", "BatchMode=yes", "-o", "ExitOnForwardFailure=yes",
            "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
            "-o", "ConnectTimeout=10", "-o", "TCPKeepAlive=yes",
            "-o", "ControlMaster=no", "-o", "ControlPath=none",
            "-R", destination, cfg["peer_alias"]]


def check_reconnect(cfg, name):
    before = properties(name)
    siblings = {f["name"]: properties(f["name"])["pid"]
                for f in cfg["forwards"] if f["name"] != name}
    if before["status"] != "online" or not before["pid"]:
        raise RuntimeError("tunnel must be online before the reconnect check")
    os.kill(before["pid"], signal.SIGKILL)
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        after = properties(name)
        if (after["status"] == "online" and after["pid"] not in (0, before["pid"])
                and after["restarts"] > before["restarts"]):
            if any(properties(other)["pid"] != pid for other, pid in siblings.items()):
                raise RuntimeError("another service unexpectedly restarted")
            print(json.dumps({"automatic_restart_verified": True, "name": name,
                              "other_service_pids_unchanged": True, "service": after}, indent=2))
            return
        time.sleep(0.5)
    raise RuntimeError("tunnel did not automatically recover within 25 seconds")


def main():
    os.umask(0o077)
    os.chdir(BASE)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("start", "stop", "restart", "status", "run", "check-reconnect"))
    parser.add_argument("--service", help="one named service; omit for all on start/stop/restart/status")
    args = parser.parse_args()
    cfg = config()
    forwards = select(cfg, args.service)
    if args.action in ("run", "check-reconnect") and args.service is None:
        raise RuntimeError("this action requires --service NAME")
    if args.action == "run":
        command = ssh_args(cfg, forwards[0])
        os.execv(command[0], command)
    elif args.action == "check-reconnect":
        check_reconnect(cfg, args.service)
    elif args.action in ("start", "stop", "restart"):
        for forward in forwards:
            if args.action != "start":
                stop(forward["name"])
            if args.action != "stop":
                start(forward["name"])
        pm2("save")
    else:
        print(json.dumps({"remote_bind": "127.0.0.1", "services": [
            {**f, "app": app(f["name"]), "service": properties(f["name"])} for f in forwards
        ]}, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, KeyError, ValueError, TypeError, subprocess.CalledProcessError) as error:
        raise SystemExit(str(error)) from None
