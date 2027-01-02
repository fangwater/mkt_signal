#!/usr/bin/env python3
"""Replace one Exec account's persist_manager with trading stopped.

Runs on the Exec host. Dry-run by default; --execute stops trading, cancels all
open orders and restarts. See docs/exec_persist_manager_restart.md.
"""
import argparse, fcntl, glob, hashlib, json, os, pathlib, re, shutil, subprocess, sys, time, urllib.request

P = pathlib.Path
COMM = {"te": "trade_engine", "pm": "persist_manager", "pt": "exec-pre-trade", "am": "account_monitor"}
SCRIPT = {"te": "exec_trade_engine", "pm": "exec_persist_manager", "pt": "exec_pre_trade"}
# Runs inside the account directory with env.sh sourced. Prints no credentials.
LOOKUP = r'''
import json,sys,urllib.parse
sys.path.insert(0,"scripts"); venue=sys.argv[1]; out=[]
for oid,sym in json.loads(sys.argv[2]):
    if venue=="okex-futures":
        import okx_swap_open_orders as o
        k,s,p=o.load_credentials()
        assert sym.endswith("USDT")
        q=urllib.parse.urlencode({"instId":sym[:-4]+"-USDT-SWAP","clOrdId":str(oid)})
        st,body,_=o.request_okx_private(o.DEFAULT_BASE_URL.rstrip("/"),"GET","/api/v5/trade/order?"+q,k,s,p)
    elif venue=="rapidx":
        import hashlib,hmac,http.client,os,re,time
        ip=re.search(r'^local_ips\s*=\s*\[\s*"([0-9.]+)"',open("trade_engine.toml").read(),re.M)[1]
        host=urllib.parse.urlsplit(os.environ.get("LTP_REST_URL") or "https://api.liquiditytech.com").netloc
        q="clientOrderId="+str(oid); now=time.time(); nonce=str(int(now))
        head={"Content-Type":"application/json","X-MBX-APIKEY":os.environ["LTP_API_KEY"],"nonce":nonce,"ts":str(int(now*1e6)),
              "signature":hmac.new(os.environ["LTP_API_SECRET"].encode(),(q+"&"+nonce).encode(),hashlib.sha256).hexdigest()}
        c=http.client.HTTPSConnection(host,timeout=8,source_address=(ip,0)); c.request("GET","/api/v1/trading/order?"+q,headers=head)
        x=c.getresponse(); st,body=x.status,x.read().decode(); data=(json.loads(body) if st==200 else {}).get("data")
        if data and (data.get("portfolioId")!=os.environ["LTP_PORTFOLIO_ID"] or str(data.get("clientOrderId"))!=str(oid)): body="scope mismatch"
    else:
        import binance_cancel_all_std_um_ws_orders as o
        from binance_local_ip import resolve_local_address
        k,s=o.load_credentials(); ip,_=resolve_local_address(env_dir=".")
        st,body,_=o.signed_rest_request(base_url="https://fapi.binance.com",path="/fapi/v1/order",params={"symbol":sym,"origClientOrderId":str(oid),"recvWindow":"5000"},api_key=k,api_secret=s,method="GET",timeout=8,local_address=ip)
    out.append([oid,st,body])
print("LOOKUP "+json.dumps(out))
'''


def classify(venue, status, body):
    """Return absent, zero, filled, open or unknown for one exchange order reply."""
    try:
        reply = json.loads(body)
        if venue == "okex-futures":
            code = str(reply["code"])
            if code == "51603":
                return "absent"
            if code != "0" or len(reply["data"]) != 1:
                return "unknown"
            state, filled = reply["data"][0]["state"], float(reply["data"][0]["accFillSz"] or 0)
            done = state in ("canceled", "filled", "mmp_canceled")
        elif venue == "rapidx":
            if status != 200:
                return "unknown"
            if reply["code"] == 401018:
                return "absent"
            if reply["code"] not in (200, 200000):
                return "unknown"
            state, filled = reply["data"]["orderState"], float(reply["data"]["executedQty"])
            done = state in ("FILLED", "CANCELLED", "CANCELED", "EXPIRED", "REJECT", "REJECTED", "FAIL")
        else:
            if reply.get("code") == -2013:
                return "absent"
            if status != 200:
                return "unknown"
            state, filled = reply["status"], float(reply["executedQty"])
            done = state in ("CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED", "FILLED")
    except (ValueError, KeyError, TypeError, AttributeError):
        return "unknown"
    if filled:
        return "filled"
    return "zero" if done else "open"


def open_count(venue, rc, text):
    """Open orders reported by the cancel script, or None when the query failed."""
    if "[query] failed" in text or "ERROR" in text:
        return None
    if venue == "okex-futures":
        found = re.findall(r"^Open orders count: (\d+)$", text, re.M)
    elif venue == "rapidx":
        found = re.findall(r"^\[plan\] backend=ltp .*spot_open_orders=(\d+) margin_open_orders=(\d+) perp_open_orders=(\d+) ", text, re.M)
        if found and found[0][:2] != ("0", "0"):
            raise RuntimeError("the portfolio has spot or margin orders; the cancel tool would remove them")
        found = [x[2] for x in found]
    else:
        found = re.findall(r"^\[plan\] open_orders=(\d+) ", text, re.M)
        if re.search(r"^\[plan\] no open UM futures orders found$", text, re.M):
            found = ["0"]
    return int(found[0]) if found and rc == 0 else None


def close_receipt(path, backup_dir):
    """Record zero executed lots for one proven-unfilled order, keeping the original."""
    path = P(path)
    text = path.read_text()
    assert json.loads(text)["final_lots"] is None and text.count('"final_lots":null') == 1, path
    backup = P(backup_dir) / (path.stem + ".original.json")
    with backup.open("x") as f:
        f.write(text)
    tmp = path.with_name(path.name + ".writing")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, path.stat().st_mode & 0o777)
    with os.fdopen(fd, "w") as f:
        f.write(text.replace('"final_lots":null', '"final_lots":0'))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def say(*a):
    print(time.strftime("%H:%M:%S", time.gmtime()), *a, flush=True)


def sha(p):
    return hashlib.sha256(P(p).read_bytes()).hexdigest()


class Account:
    def __init__(self, name, work):
        self.dir = P.home() / name
        assert self.dir.resolve() == self.dir and self.dir.is_dir()
        self.work = P(work) / name
        self.work.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.env = dict(os.environ, PATH=f"{P.home()}/.local/bin:" + os.environ["PATH"], PYTHONDONTWRITEBYTECODE="1")
        keys = "EXEC_VENUE EXEC_VIZ_PORT BINANCE_ACCOUNT_MODE TRADE_ENGINE_EXEC_BACKEND_MAP"
        r = self.bash('for k in ' + keys + '; do printf "%s=%s\\n" "$k" "${!k:-}"; done')
        conf = dict(x.split("=", 1) for x in r.stdout.splitlines() if x.split("=")[0] in keys.split())
        self.venue, self.port = conf["EXEC_VENUE"], int(conf["EXEC_VIZ_PORT"])
        rapidx = conf["TRADE_ENGINE_EXEC_BACKEND_MAP"] == "binance=ltp" and self.venue == "binance-futures"
        assert rapidx or "ltp" not in conf["TRADE_ENGINE_EXEC_BACKEND_MAP"], "unsupported RapidX mapping"
        self.api = "rapidx" if rapidx else self.venue
        self.comm = dict(COMM, am="rapidx_account_") if rapidx else COMM  # kernel names stop at 15 characters
        assert rapidx or self.venue == "okex-futures" or (self.venue, conf["BINANCE_ACCOUNT_MODE"]) == ("binance-futures", "STANDARD")
        self.db = self.dir / "data/persist_manager"

    def bash(self, script, *args, timeout=60):
        return subprocess.run(["bash", "-c", "set +x; source ./env.sh >/dev/null 2>&1; " + script, "_", *args],
                              cwd=self.dir, env=self.env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout)

    def pid(self, c):
        found = []
        for x in subprocess.run(["pgrep", "-x", self.comm[c]], text=True, capture_output=True).stdout.split():
            try:
                if P("/proc", x, "cwd").resolve() == self.dir:
                    found.append(int(x))
            except (FileNotFoundError, PermissionError):
                pass
        assert len(found) <= 1, (c, found)
        return found[0] if found else None

    def snap(self):
        o = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        entries = json.load(o.open(f"http://127.0.0.1:{self.port}/snapshot", timeout=5))["entries"]
        state, = [e["entry"] for e in entries if e.get("type") == "exec_pre_trade_state"]
        return state

    def orders(self, cancel=False):
        """Open-order count, or None. A failed query is retried; a cancel pass runs once."""
        for attempt in range(1 if cancel else 4):
            if attempt:
                time.sleep(2)
            count = self.run_orders(cancel)
            if count is not None:
                break
        return count

    def run_orders(self, cancel):
        if self.api == "rapidx":
            cmd = "./rapidx_open_orders --exchange binance" + (" --execute" if cancel else "")
        elif self.venue == "okex-futures":
            cmd = "python3 scripts/okx_swap_open_orders.py --inst-type SWAP --quote-ccy USDT --fetch-all --max-pages 0" + (" --cancel" if cancel else "")
        else:
            cmd = 'python3 scripts/binance_cancel_all_std_um_ws_orders.py --env-dir "$PWD"' + (" --execute" if cancel else "")
        r = self.bash("exec " + cmd, timeout=120)
        with (self.work / "orders.log").open("a") as f:
            f.write(r.stdout + r.stderr)
        return open_count(self.api, r.returncode, r.stdout + r.stderr)

    def unresolved(self):
        out = []
        for f in glob.glob(str(self.dir / "data/paced_orders/*/*.json")):
            try:
                j = json.loads(P(f).read_text())
                if j["final_lots"] is None:
                    out.append((f, j["id"], j["symbol"], P(f).stat().st_mtime))
            except FileNotFoundError:
                pass
        return out

    def lookup(self, rows):
        if not rows:
            return {}
        r = self.bash('exec python3 -c "$1" "$2" "$3"', LOOKUP, self.api, json.dumps([[x[1], x[2]] for x in rows]), timeout=30 + 9 * len(rows))
        line = [x for x in r.stdout.splitlines() if x.startswith("LOOKUP ")]
        assert r.returncode == 0 and len(line) == 1, "order lookup failed"
        with (self.work / "lookup.log").open("a") as f:
            f.write(line[0] + "\n")
        return {oid: classify(self.api, st, body) for oid, st, body in json.loads(line[0][7:])}

    def resolve(self, since):
        """With pre-trade down, close orders proven to have zero fills. Anything else raises."""
        assert not self.pid("pt")
        rows = self.unresolved()
        states = self.lookup(rows)
        say("unresolved Paced orders", len(rows), sorted(states.items()))
        for f, oid, sym, mtime in rows:
            # An absent order proves no fill only if it belongs to this maintenance.
            if not (states[oid] == "zero" or (states[oid] == "absent" and mtime >= since - 600)):
                raise RuntimeError(f"MANUAL CHECK {sym} {oid} {states[oid]}")
        for f, *_ in rows:
            close_receipt(f, self.work)

    def wrapper(self, action, c):
        cmd = [f"scripts/{action}_{SCRIPT[c]}.sh"]
        if (action, c) == ("start", "pt"):
            cmd += ["--venue", self.venue, "--config-reload-ms", "30000"]
        say(action, c)
        with (self.work / f"{action}-{c}.log").open("a") as f:
            rc = subprocess.run(cmd, cwd=self.dir, env=self.env, stdin=subprocess.DEVNULL, stdout=f, stderr=f, timeout=60,
                                umask=0o002 if action == "start" and c != "te" else 0o077).returncode
        end = time.time() + 15
        while time.time() < end and bool(self.pid(c)) != (action == "start"):
            time.sleep(.2)
        assert rc == 0 and bool(self.pid(c)) == (action == "start"), (action, c, rc)

    def wal(self):
        sizes = [x.stat().st_size for x in self.db.glob("[0-9]*.log")]
        return f"{len(sizes)} files {sum(sizes) // 10**6} MB"

    def install(self, src):
        tmp = self.dir / "persist_manager.next"
        shutil.copyfile(src, tmp)
        tmp.chmod(0o755)
        os.replace(tmp, self.dir / "persist_manager")

    def start_pm(self):
        t0 = time.time()
        self.wrapper("start", "pm")
        while time.time() < t0 + 300:
            log = self.db / "LOG"
            text = log.read_text(errors="ignore") if log.exists() and log.stat().st_mtime >= t0 else ""
            assert self.pid("pm"), "persist_manager exited"
            if "recovery_finished" in text and "DB pointer" in text:
                time.sleep(2)
                assert self.pid("pm")
                return say("pm ready after", round(time.time() - t0 - 2, 1), "s, WAL", self.wal())
            time.sleep(.3)
        raise RuntimeError("persist_manager not ready")

    def start_pt(self, since):
        for _ in range(3):
            self.resolve(since)
            t0 = time.time()
            try:
                self.wrapper("start", "pt")
            except AssertionError as e:
                say("pt start failed", e)
                continue
            while time.time() < t0 + 90:
                if not self.pid("pt"):
                    say("pt exited, retry")
                    break
                try:
                    s = self.snap()
                    if s["ts_ms"] / 1000 > t0 + 1 and s["position_ready"] and s["rows"]:
                        return say("pt ready after", round(time.time() - t0, 1), "s", brief(s))
                except Exception:
                    pass
                time.sleep(.5)
            else:
                raise RuntimeError("pre-trade alive but not ready")
        raise RuntimeError("pre-trade did not start")


def brief(s):
    r = s["rows"]
    return dict(age=round(time.time() - s["ts_ms"] / 1000, 1), ready=s["position_ready"], rows=len(r),
                live=sum(bool(x.get("live_order_qty")) for x in r), unallocated=sum(x.get("position_allocated") is False for x in r))


def positions(s):
    return {x["symbol"]: x["account_position_qty"] for x in s["rows"]}


def maintain(a, cand, want):
    old = a.work / "persist_manager.old"
    if not old.exists():
        shutil.copy2(a.dir / "persist_manager", old)
    am = a.pid("am")
    end = time.time() + 20
    while time.time() < end and brief(a.snap())["live"]:
        time.sleep(.3)
    t, done = time.time(), False
    try:
        a.wrapper("stop", "te")
        for _ in range(5):
            a.orders(cancel=True)
            time.sleep(1)
            left = a.orders()
            say("open orders at venue", left)
            if left == 0:
                break
        else:
            raise RuntimeError("open orders remain")
        last, stable = None, 0
        for _ in range(40):
            s = a.snap()
            stable = stable + 1 if positions(s) == last else 0
            last = positions(s)
            if stable >= 10 and not brief(s)["live"]:
                break
            time.sleep(1)
        say("settled", brief(s), "stable samples", stable)
        assert stable >= 10
        a.wrapper("stop", "pt")
        assert a.orders() == 0
        a.resolve(t)
        a.wrapper("stop", "pm")
        a.install(cand)
        assert sha(a.dir / "persist_manager") == want
        done = True
    finally:
        if not a.pid("pm"):
            try:
                a.start_pm()
            except Exception as e:
                say("NEW persist_manager FAILED, restoring the old binary", repr(e))
                if a.pid("pm"):
                    a.wrapper("stop", "pm")
                a.install(old)
                a.start_pm()
        if not a.pid("te"):
            a.wrapper("start", "te")
            time.sleep(3)
        if not a.pid("pt"):
            a.start_pt(t)
        say("downtime", round(time.time() - t, 1), "s, completed", done, {c: a.pid(c) for c in COMM})
    assert a.pid("am") == am and sha(P("/proc", str(a.pid("pm")), "exe")) == want
    now = positions(a.snap())
    say("position changes since settle", {k: (last.get(k), now.get(k)) for k in set(last) | set(now) if last.get(k) != now.get(k)})


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--env-name", required=True)
    ap.add_argument("--binary", required=True, type=P, help="candidate persist_manager")
    ap.add_argument("--sha256", required=True)
    ap.add_argument("--work", required=True, type=P, help="private directory for backups and logs")
    ap.add_argument("--execute", action="store_true")
    x = ap.parse_args()
    assert sha(x.binary) == x.sha256, "candidate SHA-256"
    a = Account(x.env_name, x.work)
    lock = (a.work / "lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    pids = {c: a.pid(c) for c in COMM}
    assert all(pids.values()), pids
    assert shutil.disk_usage(a.dir).free > 12 * 2**30, "disk space"
    s = a.snap()
    assert s["position_ready"] and time.time() - s["ts_ms"] / 1000 < 5 and not brief(s)["unallocated"], brief(s)
    opened = a.orders()
    assert opened is not None, "open-order query"
    states = a.lookup(a.unresolved()[:3])
    say("preflight", x.env_name, a.venue, brief(s), "WAL", a.wal(), "venue orders", opened, "order lookup", sorted(states.values()))
    if not x.execute:
        return say("DRY RUN OK")
    maintain(a, x.binary, x.sha256)
    say("DONE")


if __name__ == "__main__":
    main()
