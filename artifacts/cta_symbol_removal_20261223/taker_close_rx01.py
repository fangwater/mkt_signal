"""Close the removed symbols' leftovers on rx01 with one taker order each.

Adds a temporary per-symbol `ctaker` override, waits until flat, then removes it.
Concatenate after remove_symbols.py (without its entry point), like clear_paused.py.
"""
import sys

EXEC = 'http://127.0.0.1:18166'


def exec_api(path, body=None):
    request = urllib.request.Request(EXEC + path, data=None if body is None else json.dumps(body).encode(),
                                     headers={'Content-Type': 'application/json'})
    try:
        with OPENER.open(request, timeout=10) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        raise SystemExit(f'{path}: HTTP {error.code}: {error.read().decode()[:400]}')


def load(name):
    return exec_api('/api/strategy?name=' + name)['config']


def leftovers():
    return [r for r in exec_rows()['binance_exec_rx01']['rows'] if r['symbol'] in SYMBOLS and r['current_qty']]


def put(name, change):
    # Saving replaces the whole table, so stay clear of the quarter-hour target publications.
    while not 60 < time.time() % 900 < 780:
        time.sleep(5)
    before = load(name)
    config = {k: v for k, v in before.items() if k != 'updated_at_us'}
    overrides = change(dict(config.pop('symbol_overrides', {})))
    if overrides:
        config['symbol_overrides'] = overrides
    after = exec_api('/api/strategy', {'strategy_name': name, 'config': config})['config']
    strip = lambda c: {k: v for k, v in c.items() if k not in ('updated_at_us', 'symbol_overrides')}
    assert strip(after) == strip(before), 'unrelated configuration changed'
    print(name, 'overrides', after.get('symbol_overrides', {}), flush=True)


def close(execute):
    by_strategy = {}
    for row in leftovers():
        assert row['target_qty'] == 0, row['symbol']
        by_strategy.setdefault(row['strategy_name'], []).append(row['symbol'])
        print(row['strategy_name'], row['symbol'], round(row['current_usdt'], 1), row['algorithm'])
    for name, symbols in by_strategy.items():
        targets = load(name)['targets']
        assert all(targets[s]['qty'] in ('clear', 0) for s in symbols), 'target is not clear'
    if not execute:
        return
    for name, symbols in by_strategy.items():
        put(name, lambda o: {**o, **{s: {'algorithm': 'ctaker'} for s in symbols}})
    deadline = time.time() + 40
    while leftovers() and time.time() < deadline:
        time.sleep(2)
    print('remaining', [(r['symbol'], round(r['current_usdt'], 2), r['algorithm'], r['completion_reason']) for r in leftovers()])
    for name, symbols in by_strategy.items():
        put(name, lambda o: {k: v for k, v in o.items() if k not in symbols})


close('--execute' in sys.argv)
