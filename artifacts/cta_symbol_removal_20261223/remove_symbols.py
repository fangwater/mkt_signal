"""Remove retired symbols from the live CTA Prep/Spread catalogs.

Default is a read-only preview. `--execute` saves through the revision-checked
config API. Published tables then send `clear` for the removed symbols, and the
Exec accounts close them with their own templates.
"""
import argparse
import copy
import json
import time
import tomllib
import urllib.error
import urllib.request
from pathlib import Path

SYMBOLS = {'BELUSDT', 'BANDUSDT', 'ZRXUSDT', 'KNCUSDT', 'QTUMUSDT', 'ONTUSDT', '1INCHUSDT',
           'YFIUSDT', 'KSMUSDT', 'SNXUSDT', 'THETAUSDT', 'ENJUSDT', 'IOTAUSDT'}
WORKERS = ['cta-prep-binance-futures', 'cta-factor-spread']
MANAGER = Path.home() / 'crypto_cta_manager'
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def api(path, body=None):
    request = urllib.request.Request('http://127.0.0.1:19220' + path,
                                     data=None if body is None else json.dumps(body).encode(),
                                     headers={'Content-Type': 'application/json'})
    try:
        with OPENER.open(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        raise SystemExit(f'{path}: HTTP {error.code}: {error.read().decode()[:600]}')


def catalog(worker):
    return api('/api/config?worker=' + worker)


def without(doc):
    out = copy.deepcopy(doc)
    out['factor_rules'] = [r for r in doc['factor_rules'] if r['标的'] not in SYMBOLS]
    overrides = (out.get('signal') or {}).get('symbol_overrides')
    if overrides:
        out['signal']['symbol_overrides'] = {k: v for k, v in overrides.items() if k not in SYMBOLS}
    return out


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
    path.chmod(0o600)


def exec_rows():
    config = tomllib.loads((MANAGER / 'config/cta-manager.toml').read_text())
    out = {}
    for source in config['sources']:
        if source['id'] not in ('binance_exec_rx01', 'binance_exec_lgq_rx02_27', 'binance_exec_rx03'):
            continue
        with OPENER.open(source['exec_viz_url'].rstrip('/') + '/snapshot', timeout=20) as response:
            value = json.load(response)
        out[source['id']] = next(e['entry'] for e in value['entries'] if e['channel'] == 'exec_pre_trade_state')
    return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    before = {w: catalog(w) for w in WORKERS}
    changes = []
    for worker, value in before.items():
        for name, doc in value['plan']['combinations'].items():
            after = without(doc)
            if after == doc:
                continue
            api('/api/preview', {'worker': worker, 'expected_revision': value['revision'], 'combination': after})
            changes.append((worker, name, doc, after))
            print(f"{name}: rules {len(doc['factor_rules'])} -> {len(after['factor_rules'])}, enabled={doc['signal']['enabled']}")
    print('rules removed', sum(len(b['factor_rules']) - len(a['factor_rules']) for _, _, b, a in changes))
    if not args.execute:
        return
    audit = MANAGER / 'maintenance-backups' / ('cta_symbol_removal_' + time.strftime('%Y%m%dT%H%M%SZ', time.gmtime()))
    audit.mkdir(mode=0o700)
    save(audit / 'catalogs-before.json', before)
    save(audit / 'execution-before.json', exec_rows())
    print('audit', audit, flush=True)
    revision = {w: v['revision'] for w, v in before.items()}
    for worker, name, _, after in changes:
        revision[worker] = api('/api/combinations', {'worker': worker, 'expected_revision': revision[worker], 'combination': after})['revision']
        print('saved', name, flush=True)
    for worker in WORKERS:
        current = catalog(worker)
        assert current['revision'] == revision[worker], 'catalog changed during removal'
        groups = {k: [s for s in v if s not in SYMBOLS] for k, v in (current['plan'].get('symbol_groups') or {}).items()}
        if groups != (current['plan'].get('symbol_groups') or {}):
            request = {'worker': worker, 'expected_revision': current['revision'], 'symbol_groups': groups}
            api('/api/symbol-groups/preview', request)
            api('/api/symbol-groups', request)
            print('saved symbol groups', worker, flush=True)
    for worker in WORKERS:
        current = catalog(worker)
        for name, doc in current['plan']['combinations'].items():
            assert doc == without(before[worker]['plan']['combinations'][name]), f'unrelated change in {name}'
        assert not any(SYMBOLS & set(v) for v in (current['plan'].get('symbol_groups') or {}).values())
        save(audit / f'{worker}-after.json', current)
    print('verified: only the listed symbols were removed')


if __name__ == '__main__':
    main()
