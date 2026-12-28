"""编译 UTC 当日使用的五分钟表。外盘历史只出现在盘前。"""
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo
from pathlib import Path
import argparse
import json


def check(ok):
    if not ok:
        raise ValueError("invalid or future decision calibration")


def stamp(d):
    return int(datetime.combine(d, time(), timezone.utc).timestamp())*1000000


def windows(day):
    # 2026 年美股完整交易日。休市、提前收市和未核定年份禁用整条曲线。
    closed = "01-01 01-19 02-16 04-03 05-25 06-19 07-03 09-07 11-26 11-27 12-24 12-25".split()
    for d in (day-timedelta(days=1), day):
        if d.year != 2026 or d.weekday() >= 5 or d.isoformat()[5:] in closed:
            continue
        begin = int(datetime.combine(d, time(4), ZoneInfo("America/New_York")).timestamp())*1000000
        if begin + 192*300000000 > stamp(day):
            yield begin


def prepare(prior, releases, day, roster=None):
    start = stamp(day)
    check(len(prior["days"]) == 5 and sorted(set(prior["days"])) == prior["days"]
          and stamp(date.fromisoformat(prior["days"][-1])) < start)
    ivp = []
    for name, p in sorted(releases.items()):
        symbol = name + "USDT"
        if roster is not None and symbol not in roster:
            continue
        t = p.get("time_fit") or {}
        v = t.get("volume")
        if not v:
            continue
        check(p["instrument"] == "US_LSEG:"+v["ric"] and v["ric"].rsplit(".",1)[0] == name
              and t["time_features"] == ["volume5"] and v["step_ms"] == 300000
              and p["issued"] == v["asof"] and p["issued"]*1000 <= start
              and v["lag_days"] == 7 and len(v["values"]) == 192 and len(t["center"]) == 1
              and len(t["interaction"]) == 1 and len(t["ends"]) >= 3
              and max(t["ends"]) <= p["issued"])
        days = [v["source_days"], *v["proxy_days"].values()]
        check(all(len(group) >= 3 and sorted(set(group)) == group for group in days))
        # 成交日结束后再留满七个自然日。纳入所有代理标的的最迟日期。
        through = max(stamp(date.fromisoformat(g[-1])) for g in days)
        check(through + 8*86400000000 == v["available"]*1000 <= p["issued"]*1000)
        ivp.append(dict(symbol=symbol, through_us=through, trained_us=p["issued"]*1000,
                        beta=t["beta"], gamma=t["interaction"][0], center=t["center"][0],
                        values=v["values"], proxy=bool(v["proxy_days"])))
    return dict(**prior, day=day.isoformat(), opens=list(windows(day)), ivp=ivp)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prior", type=Path, default=Path(__file__).with_name("decision-prior.json"))
    parser.add_argument("--ivp", type=Path, required=True)
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument("--output", type=Path, required=True)
    a = parser.parse_args()
    docs = prepare(json.loads(a.prior.read_text()), json.loads(a.ivp.read_text()), a.day)
    a.output.write_text(json.dumps(docs, allow_nan=False, separators=(",", ":"))+"\n")
