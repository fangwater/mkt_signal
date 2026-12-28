"""盘前将五个指定交易日的 Kline 振幅与双向事件按计划内的合约和时段汇总。"""
import argparse
import csv
import datetime as dt
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import fmean
from zoneinfo import ZoneInfo

VENUES = ('Bitget', 'Gate')
# 与研究同一观察时段。交易资格由当日交易计划单独审批。
SESSIONS = {'pre': (240, 570), 'open': (570, 600), 'regular': (600, 870), 'late': (960, 1110)}
COUNTS = ('starts', 'low', 'high', 'low_flip', 'high_flip')


def valid(condition, reason):
    if not condition:
        raise ValueError(reason)


def validate_days(day, days):
    valid(len(days) == 5 and sorted(set(days)) == days and days[-1] < day,
          'need five distinct prior trading days')
    for x in [day, *days]:
        valid(dt.date.fromisoformat(x).isoformat() == x, 'invalid date')


def routes(plan):
    if 'plan' in plan:
        assets = plan['plan']['assets']
    else:
        assets = plan['assets']
    result = {}
    for j, item in enumerate(assets):
        name = item['symbol']
        alias = plan['mapping'][j]['asset'] if 'mapping' in plan else name.removesuffix('USDT')
        valid(name == alias + 'USDT', 'check asset to contract mapping')
        valid(len(item['contracts']) == 3, 'three routing slots required')
        for v, venue in enumerate(VENUES):
            if item['contracts'][2]['enabled'] and item['contracts'][v]['enabled']:
                valid((alias, venue) not in result, 'duplicate contract')
                result[alias, venue] = name
    return result


def make(day, days, plan, records):
    validate_days(day, days)
    mapping = routes(plan)
    groups, seen, available = defaultdict(list), set(), set()
    for row in records:
        stamp = row['day']
        if stamp not in days:
            continue
        available.add(stamp)
        sym, venue, session = row['symbol'], row['venue'], row['session']
        if (sym, venue) not in mapping:
            continue
        key = sym, venue, session
        valid(session in SESSIONS and (stamp, key) not in seen, 'invalid or duplicate daily record')
        seen.add((stamp, key))
        counts = {k: int(row[k]) for k in COUNTS}
        valid(all(float(row[k]) == counts[k] >= 0 for k in COUNTS)
              and counts['low'] + counts['high'] <= counts['starts'] <= 1440
              and counts['low_flip'] <= counts['low'] and counts['high_flip'] <= counts['high'],
              'inconsistent spread counts')
        for k in ('k_width', 'width'):
            w = float('nan') if row[k] in ('', None) else float(row[k])
            valid(math.isnan(w) or (math.isfinite(w) and w >= 0), 'bad width')
            counts[k] = w
        groups[key].append(counts)
    valid(available == set(days), 'missing scheduled trading day')
    midnight = dt.datetime.combine(dt.date.fromisoformat(day), dt.time(), ZoneInfo('America/New_York'))

    def stamp_us(minute):
        return int((midnight + dt.timedelta(minutes=minute)).timestamp()) * 1_000_000

    pool, windows = defaultdict(list), []
    for (sym, venue, session), rows in sorted(groups.items()):
        cnt = {k: sum(t[k] for t in rows) for k in COUNTS}
        widths = [r['k_width'] for r in rows if math.isfinite(r['k_width'])]
        width = fmean(widths) if widths and any(math.isfinite(r['width']) for r in rows) else None
        history = dict(days=sum(r['starts'] > 0 for r in rows), **cnt, width_bp=width, selected=False)
        start, stop = SESSIONS[session]
        windows.append(dict(symbol=mapping[sym, venue], venue=VENUES.index(venue),
                            start_us=stamp_us(start), end_us=stamp_us(stop), history=history))
        if (history['days'] >= 3 and cnt['starts'] >= 30 and width is not None and
                min(cnt['low'], cnt['high']) >= 3 and min(cnt['low_flip'], cnt['high_flip']) >= 1):
            pool[venue, session].append((-width, sym, history))
    for candidates in pool.values():
        if len(candidates) >= 10:
            for _, _, h in sorted(candidates)[:len(candidates)//5]:
                h['selected'] = True
    return dict(day=day, history_days=days, windows=windows)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--plan', type=Path, required=True)
    cli.add_argument('--daily', type=Path, required=True)
    cli.add_argument('--day', required=True)
    cli.add_argument('--history-days', nargs=5, required=True)
    cli.add_argument('--output', type=Path, required=True)
    a = cli.parse_args()
    validate_days(a.day, a.history_days)
    plan = json.loads(a.plan.read_bytes())
    if a.daily.suffix == '.parquet':
        import pandas as pd
        rows = pd.read_parquet(a.daily, filters=[('day', 'in', a.history_days)]).to_dict('records')
        result = make(a.day, a.history_days, plan, rows)
    else:
        with a.daily.open(newline='') as stream:
            result = make(a.day, a.history_days, plan, csv.DictReader(stream))
    a.output.write_text(json.dumps(result, allow_nan=False, separators=(',', ':')) + '\n')
    print(len(result['windows']), 'windows,', sum(w['history']['selected'] for w in result['windows']), 'priorities')


if __name__ == '__main__':
    main()
