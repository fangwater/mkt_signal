#!/usr/bin/python3
"""Query the live CTP account's commission and margin for named futures.

Runs inside a CTP environment directory (next to scripts/ctp_env.sh) while its
trader is running: sends `query_rates` through the private command FIFO and
reads the answer from logs/trader.log. Nothing is stopped, placed or cancelled.

    scripts/ctp_query_rates.py SHFE:hc2705 CZCE:SA701

Writes the receipt to data/rate_queries/<utc>/result.json (the format
`cn-reference import-account-rates` accepts) and prints it.
"""
import datetime
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import time

BASE = Path(__file__).resolve().parent.parent
FIFO = BASE/'run/commands.fifo'
LOG = BASE/'logs/trader.log'
TIMEOUT_SECONDS = 90
MARKET = re.compile(r'^(SHFE|INE|DCE|CZCE|CFFEX|GFEX):[A-Za-z]{1,2}\d{3,4}$')


def send(command):
    info = os.lstat(FIFO)
    if not stat.S_ISFIFO(info.st_mode) or info.st_uid != os.getuid():
        raise SystemExit('invalid private command FIFO')
    # The trader holds the FIFO open read-write, so a non-blocking open never
    # waits; ENXIO means no trader is attached.
    fd = os.open(FIFO, os.O_WRONLY | os.O_NONBLOCK)
    try:
        os.write(fd, (json.dumps(command) + '\n').encode())
    finally:
        os.close(fd)


def main():
    contracts = sys.argv[1:]
    if not contracts or any(not MARKET.match(c) for c in contracts) or len(set(contracts)) != len(contracts):
        raise SystemExit('usage: ctp_query_rates.py VENUE:symbol [VENUE:symbol ...]')
    unit = f'{BASE.name}-trader.service'
    active = subprocess.run(['systemctl', '--user', 'is-active', unit], capture_output=True, text=True)
    if active.stdout.strip() != 'active':
        raise SystemExit(f'{unit} is not running; start it with scripts/ctp_env.sh start')
    os.umask(0o077)
    run = BASE/'data/rate_queries'/datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    run.mkdir(parents=True, mode=0o700)
    wanted = {c.split(':', 1)[1] for c in contracts}
    report = None
    accepted = None
    with LOG.open() as log:
        log.seek(0, os.SEEK_END)
        send({'op': 'query_rates', 'contracts': contracts})
        started = time.monotonic()
        next_state = started + 1
        while report is None and time.monotonic() - started < TIMEOUT_SECONDS:
            if time.monotonic() >= next_state:
                send({'op': 'state'})
                next_state = time.monotonic() + 3
            for line in log:
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                kind = event.get('type')
                if accepted is None and kind == 'rates_requested' and event.get('contracts') == contracts:
                    accepted = True
                elif accepted is None and kind == 'command_rejected':
                    # `state` is never rejected: the first rejection is ours.
                    accepted = False
                    report = {'success': False, 'reason': event.get('error')}
                    break
                if kind != 'state' or not accepted:
                    continue
                state = event.get('state', {})
                account = event.get('account')
                rules = [r for r in state.get('instruments', []) if r.get('symbol') in wanted]
                if state.get('connected') and account and len(rules) == len(wanted) and all(r.get('commission') is not None and r.get('margin') is not None for r in rules):
                    report = {'success': True, 'queried_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(), 'source': f'live investor-specific CTP query via {unit}', 'trading_day': state.get('trading_day'), 'settlement_confirmed': event.get('settlement_confirmed'), 'rules': rules, 'account': {k: account.get(k) for k in ['currency', 'balance', 'available', 'curr_margin', 'commission']}, 'position_rows': len(state.get('positions', [])), 'order_rows': len(state.get('orders', [])), 'read_only': True, 'process_exit': 0}
                    break
            time.sleep(0.5)
    if report is None:
        report = {'success': False, 'reason': f'no complete rates within {TIMEOUT_SECONDS}s (accepted={accepted})'}
    report.setdefault('read_only', True)
    report['contracts'] = contracts
    report['receipt_directory'] = str(run)
    (run/'result.json').write_text(json.dumps(report, indent=2, ensure_ascii=False))
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report['success'] else 1


if __name__ == '__main__':
    sys.exit(main())
