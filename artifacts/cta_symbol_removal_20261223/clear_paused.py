"""Clear the removed symbols in paused Prep tables, which the worker no longer publishes.

Resends each table's last delivered targets with only the removed symbols set
to `clear`; every other target must still equal the live Exec target.
Concatenate after remove_symbols.py (without its entry point); see README.md.
"""
import shlex
import sys

ROOT = Path.home() / 'cta-prep-binance-futures'
PAUSED = ['cta-prep01-bn-1min-pos', 'cta-prep01-bn-5min-pos', 'cta-last-20-prep02-bn-1h-pos',
          'cta-prep03-bn-1min-pos', 'cta-prep03-bn-5min-pos']


def environment():
    out = {}
    for line in (ROOT / 'env.sh').read_text().splitlines():
        if line.startswith('export ') and '=' in line:
            key, value = line[7:].split('=', 1)
            out[key] = ''.join(shlex.split(value))
    return out


def clear_paused(execute):
    enabled = {v['plan']['combinations'][name]['signal']['enabled']
               for v in [catalog(WORKERS[0])]
               for name, strategy in v['position_strategies'].items() if strategy in PAUSED}
    assert enabled == {False}, 'a listed table is enabled'
    rows = [r for entry in exec_rows().values() for r in entry['rows']]
    payloads = []
    for name in PAUSED:
        path = ROOT / f'data/cta_prep_binance_futures/positions/{name}.deliveries.jsonl'
        payload = json.loads(path.read_text().splitlines()[-1])['target']
        assert payload['strategy_name'] == name
        for row in (r for r in rows if r['strategy_name'] == name and r['symbol'] not in SYMBOLS):
            qty = payload['targets'][row['symbol']]['qty']
            qty = 0 if qty == 'clear' else qty
            assert abs(qty - row['target_qty']) <= 1e-9 * max(1, abs(qty)), (name, row['symbol'])
        cleared = [s for s, t in payload['targets'].items() if s in SYMBOLS and t['qty'] != 'clear']
        for symbol in cleared:
            payload['targets'][symbol] = {'qty': 'clear', 'signal': 0}
        payloads.append(payload)
        print(name, 'clear', cleared, 'unchanged', len(payload['targets']) - len(cleared))
    if not execute:
        return
    env = environment()
    for payload in payloads:
        request = urllib.request.Request(env['CTA_MANAGER_API_URL'].rstrip('/') + '/catalog/position-strategies',
                                         data=json.dumps(payload).encode(),
                                         headers={'Content-Type': 'application/json',
                                                  'X-CTA-Publish-Token': env['CTA_PUBLISH_TOKEN']})
        with OPENER.open(request, timeout=15) as response:
            print(payload['strategy_name'], 'HTTP', response.status, flush=True)


clear_paused('--execute' in sys.argv)
