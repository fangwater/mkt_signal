"""Collect dated CTP statements on the designated external host and deliver verified receipts."""

import argparse
from datetime import date, datetime, timedelta
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import tempfile
import time
import tomllib
import urllib.error
import urllib.request
from zoneinfo import ZoneInfo

from parse_statement import parse_statement

SHANGHAI = ZoneInfo("Asia/Shanghai")


def atomic(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        try:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
            os.replace(f.name, path)
        finally:
            Path(f.name).unlink(missing_ok=True)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def plan(start, archive, attempts, now):
    last = now.date() - timedelta(days=int(now.hour < 18))
    candidates = []
    for i in range((last - start).days + 1):
        d = last - timedelta(days=i)
        if d.weekday() >= 5:
            continue
        day = d.strftime("%Y%m%d")
        saved = (archive / day / "receipt.json").exists()
        # Recheck recent statements for broker amendments, including the previous Friday.
        delay = 86400 if saved else (4 * 3600 if i < 10 else 7 * 86400)
        if (not saved or i < 8) and now.timestamp() - attempts.get(day, 0) >= delay:
            candidates.append((saved, attempts.get(day, 0), day))
    return [day for _, _, day in sorted(candidates)[:24]]


def collect(cfg, root, archive, days, attempts, investor):
    trade = tomllib.loads((root / "config/trade.toml").read_text())
    sdk = Path(trade["sdk_library"]).resolve()
    if hashlib.sha256(sdk.read_bytes()).hexdigest() != cfg["sdk_sha256"]:
        raise ValueError("unverified SDK")
    env = dict(
        Q_EXTERNAL_MACHINE_ID=cfg["external_machine_id"],
        Q_SDK=str(sdk),
        Q_PROD=str(int(trade["production_mode"])),
        Q_AUTH_REQUIRED=str(int(trade["require_authentication"])),
        Q_FRONT=trade["front"],
        Q_BROKER=trade["broker_id"],
        Q_USER=investor,
        Q_PASSWORD=os.environ[trade["password_env"]],
    )
    if trade["require_authentication"]:
        env.update(
            Q_AUTH=os.environ[trade["auth_code_env"]],
            Q_APP=os.environ[trade["app_id_env"]],
        )
    failures = []
    with tempfile.TemporaryDirectory(dir=archive) as scratch:
        work = Path(scratch)
        (work / "flow").mkdir(mode=0o700)
        proc = subprocess.run(
            [cfg["binary"], *days],
            cwd=work,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=65 + 42 * len(days),
            check=False,
        )
        for day in days:
            raw_path = work / (day + ".raw")
            if not raw_path.is_file():
                if not proc.returncode:
                    attempts[day] = int(time.time())
                print(day, "statement unavailable", flush=True)
                continue
            data = raw_path.read_bytes()
            folder = archive / day
            folder.mkdir(mode=0o700, exist_ok=True)
            digest = hashlib.sha256(data).hexdigest()
            original = folder / (digest + ".raw")
            if not original.exists():
                atomic(original, data)
            try:
                receipt = parse_statement(data, investor, day, cfg["source"])
            except ValueError as exc:
                failures.append((day, str(exc)))
                continue
            latest = folder / "receipt.json"
            if (
                not latest.is_file()
                or json.loads(latest.read_bytes())["sha256"] != digest
            ):
                receipt["queried_us"] = time.time_ns() // 1000
                atomic(latest, json.dumps(receipt, ensure_ascii=False).encode())
            attempts[day] = int(time.time())
            print(day, "verified", len(receipt["fees"]), "fills", flush=True)
    if proc.returncode:
        failures.append(("CTP", str(proc.returncode)))
    return failures


def deliver(cfg, archive):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    failures = []
    endpoint = cfg["manager_url"] + "/api/native/settlements/" + cfg["source"]
    headers = {"Authorization": "Bearer " + os.environ["CN_STATEMENT_UPLOAD_TOKEN"]}
    with opener.open(
        urllib.request.Request(endpoint, headers=headers), timeout=15
    ) as response:
        confirmed = json.load(response)
    for path in sorted(archive.glob("[0-9]" * 8 + "/receipt.json")):
        body = path.read_bytes()
        sha = json.loads(body)["sha256"]
        if confirmed.get(path.parent.name) == sha:
            continue
        request = urllib.request.Request(
            endpoint + "/" + path.parent.name,
            data=body,
            method="PUT",
            headers={**headers, "Content-Type": "application/json"},
        )
        try:
            with opener.open(request, timeout=15) as response:
                result = json.load(response)
            if result.get("sha256") != json.loads(body)["sha256"]:
                raise ValueError("wrong Manager receipt")
            print(path.parent.name, "archived by Manager", flush=True)
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            failures.append(
                (
                    path.parent.name,
                    type(exc).__name__ + " " + str(getattr(exc, "code", "")),
                )
            )
    return failures


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--collect-only", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    cfg = tomllib.loads(args.config.read_text())
    root = Path(cfg["account_root"])
    if (
        cfg["external_machine_id"] != Path("/etc/machine-id").read_text().strip()
        or root != Path("/home/ubuntu/ctp_chuangyuan01")
        or cfg["manager_url"] != "http://127.0.0.1:18211"
        or not re.fullmatch(r"[A-Za-z0-9_-]+", cfg["source"])
    ):
        raise SystemExit("invalid external collector binding")
    trade = tomllib.loads((root / "config/trade.toml").read_text())
    investor = os.environ[trade["user_id_env"]]
    binding = hashlib.sha256(
        (trade["broker_id"] + "\0" + investor).encode()
    ).hexdigest()
    if binding != cfg["account_sha256"]:
        raise SystemExit("broker account binding changed")
    archive = Path(cfg["archive"])
    archive.mkdir(exist_ok=True, mode=0o700)
    with (archive / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = archive / "attempts.json"
        attempts = json.loads(state.read_bytes()) if state.exists() else {}
        now = datetime.now(SHANGHAI)
        days = plan(date.fromisoformat(cfg["start_date"]), archive, attempts, now)
        failures = []
        if days:
            try:
                failures = collect(cfg, root, archive, days, attempts, investor)
            except (OSError, subprocess.TimeoutExpired) as exc:
                # A failed broker connection must not delay delivery of verified days.
                failures.append(("CTP", type(exc).__name__))
        atomic(state, json.dumps(attempts).encode())
        if not args.collect_only:
            failures += deliver(cfg, archive)
        if failures:
            raise SystemExit("settlement collection pending: " + repr(failures))


if __name__ == "__main__":
    main()
