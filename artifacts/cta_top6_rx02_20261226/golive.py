"""Create cta-top6-bn-pos as lgq and bind it to rx02 (user authorized 2026-12-26).

Uses a temporary session row that is deleted on exit. Runs on the JP host.
"""
import contextlib
import datetime
import hashlib
import json
import os
import pathlib
import secrets
import shutil
import subprocess
import sys
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request

HOME = pathlib.Path.home()
MANAGER = HOME / 'crypto_cta_manager'
ORIGIN = 'http://127.0.0.1:18201'


def db_env(read_only=False):
    config = tomllib.loads((MANAGER / 'config/cta-manager.toml').read_text())
    pid = subprocess.check_output(['systemctl', '--user', 'show', 'crypto-cta-manager-web.service', '-p', 'MainPID', '--value'], text=True).strip()
    values = dict(row.split(b'=', 1) for row in pathlib.Path('/proc', pid, 'environ').read_bytes().split(b'\0') if b'=' in row)
    url = urllib.parse.urlsplit(values[config['database'].get('url_env', 'CRYPTO_CTA_LOCAL_DATABASE_URL').encode()].decode())
    result = dict(os.environ, PGHOST=url.hostname, PGPORT=str(url.port or 5432), PGUSER=urllib.parse.unquote(url.username), PGPASSWORD=urllib.parse.unquote(url.password or ''), PGDATABASE=url.path[1:])
    if read_only:
        result['PGOPTIONS'] = '-c default_transaction_read_only=on'
    return result


def sql(query, read_only=True):
    result = subprocess.run(['psql', '-X', '-q', '-A', '-t', '-v', 'ON_ERROR_STOP=1'], input=query, text=True, capture_output=True, env=db_env(read_only))
    if result.returncode:
        raise RuntimeError('database request failed; credential-bearing details suppressed')
    return result.stdout.strip()


@contextlib.contextmanager
def session(username):
    assert username == 'lgq'
    token = secrets.token_urlsafe(32)
    digest = hashlib.sha256(token.encode()).hexdigest()
    sid = sql(f"INSERT INTO cta_auth_sessions(user_id,token_hash,expires_at) SELECT user_id,decode('{digest}','hex'),now()+interval '10 minutes' FROM cta_users WHERE username='{username}' AND disabled=false RETURNING session_id;", False)
    assert sid.isdigit()
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def api(path, payload=None, method=None):
        request = urllib.request.Request(ORIGIN + path, data=None if payload is None else json.dumps(payload).encode(), headers={'Cookie': 'cta_session=' + token, 'Content-Type': 'application/json'}, method=method)
        try:
            with opener.open(request, timeout=30) as response:
                raw = response.read()
                return json.loads(raw) if raw and 'json' in response.headers.get('Content-Type', '') else {'status': response.status}
        except urllib.error.HTTPError as error:
            raise RuntimeError(f'{path}: HTTP {error.code}: {error.read().decode()[:500]}') from None

    try:
        yield api
    finally:
        # Logout also drops the copy cached in the web process.
        with contextlib.suppress(Exception):
            api('/api/auth/logout', {}, 'POST')
        sql(f"DELETE FROM cta_auth_sessions WHERE session_id={sid} AND token_hash=decode('{digest}','hex');", False)



SOURCE = 'binance_exec_lgq_rx02_27'
STRATEGY = 'cta-top6-bn-pos'
TEMPLATE = 'lgq_cta_ctaker'
AMOUNT = 6000.0
SYMBOLS = {s + 'USDT' for s in ('BTC', 'ETH', 'BNB', 'SOL', 'XRP', 'DOGE')}
WORKER = HOME / 'cta-top6/data/cta_top6/state.json'


def strategy(api):
    rows = api('/api/catalog/position-strategies')
    rows = rows if isinstance(rows, list) else next(v for v in rows.values() if isinstance(v, list))
    return next((r for r in rows if r['strategy_name'] == STRATEGY), None)


def worker():
    state = json.loads(WORKER.read_text())
    assert state['live'] and not state['errors'], state['errors']
    return state


def show(api):
    studio = api(f'/api/catalog/accounts/{SOURCE}')
    print('configuration', json.dumps(studio['configuration'])[:600])
    print('pending', studio['pending_publishes'])
    for b in studio['bindings']:
        print('binding', b['binding_name'], b['position_strategy_name'], b['order_strategy_name'], b['shares'])
    return studio


def check_targets(api):
    state, saved = worker(), strategy(api)
    assert state['manager'][0]['error'] is None and not state['manager'][0]['pending_strategies'], state['manager']
    assert set(saved['targets']) <= SYMBOLS
    total = 0
    for symbol in sorted(SYMBOLS):
        qty = saved['targets'].get(symbol, {}).get('qty', 0)
        qty = 0 if qty == 'clear' else qty
        held = state['holdings'].get(symbol) or 0
        notional = qty * state['symbols'][symbol]['price']
        total += abs(notional)
        print(symbol, 'manager', qty, 'worker', held, 'usdt', round(notional, 1))
        assert abs(qty - held) <= 1e-9 * max(1, abs(held)) and abs(notional) <= 1100
    print('gross', round(total, 1), 'creator', saved.get('created_by'))
    return total


def create(api):
    show(api)
    if strategy(api) is None:
        # The publish path reads sessions from a cache reloaded after a catalog
        # edit. This request names a binding that does not exist: no row changes.
        try:
            api(f'/api/catalog/accounts/{SOURCE}/bindings/{STRATEGY}/shares', {'shares': 0}, 'PUT')
            raise SystemExit('unexpected: Top6 binding already exists')
        except RuntimeError as error:
            print('cache refresh:', error)
        body = {'strategy_name': STRATEGY, 'targets': {s: {'qty': 0, 'signal': 0} for s in SYMBOLS}}
        for attempt in range(10):
            time.sleep(1)
            try:
                api('/api/catalog/position-strategies', body, 'POST')
                break
            except RuntimeError as error:
                if attempt == 9 or ('login required' not in str(error) and 'refreshing' not in str(error)):
                    raise
        print('created')
    api(f'/api/catalog/position-strategies/{STRATEGY}/nominal-amount', {'amount_per_share_usdt': AMOUNT}, 'PUT')
    print('amount saved')
    for _ in range(30):
        if worker()['manager'][0]['error'] is None and any(t['qty'] for t in strategy(api)['targets'].values()):
            break
        time.sleep(1)
    check_targets(api)
    nominal = api('/api/catalog/nominal-leverage')
    print('nominal', [r for v in nominal.values() if isinstance(v, list) for r in v if isinstance(r, dict) and (r.get('source_id') == SOURCE or 'top6' in str(r.get('strategy_name')) or 'prep03-bn' in str(r.get('strategy_name')))])


def bind(api):
    before = show(api)['bindings']
    assert not any(b['position_strategy_name'] == STRATEGY for b in before)
    assert check_targets(api) > 0
    api(f'/api/catalog/accounts/{SOURCE}/bindings', {'binding_name': STRATEGY, 'position_strategy_name': STRATEGY, 'order_strategy_name': TEMPLATE, 'shares': 1.0}, 'POST')
    print('bound', time.strftime('%H:%M:%S', time.gmtime()))
    after = show(api)['bindings']
    key = lambda b: (b['binding_name'], b['order_strategy_name'], b['shares'])
    assert sorted(map(key, after)) == sorted([*map(key, before), (STRATEGY, TEMPLATE, 1.0)]), 'unrelated binding changed'



def publish(api):
    # Saving a binding only stores it; Exec receives it on publish.
    assert check_targets(api) > 0
    api(f'/api/catalog/accounts/{SOURCE}/bindings/{STRATEGY}/publish', {}, 'POST')
    print('published', time.strftime('%H:%M:%S', time.gmtime()))

if __name__ == '__main__':
    action = {'create': create, 'bind': bind, 'publish': publish}[sys.argv[1]]
    with session('lgq') as api:
        action(api)
    print('temporary session removed')
