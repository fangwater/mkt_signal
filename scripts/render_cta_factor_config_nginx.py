#!/usr/bin/env python3
"""Render the unified CTA config gateway. Printing only; never installs/reloads."""
import argparse
from pathlib import Path
import re

PERP = {
    's41': ('binance_exec_rx01', 19227),
    'top6': ('binance_exec_lgq_rx02_27', 19226),
    's41-btc-eth-sol-bnb': ('binance_exec_rx03', 19228),
}


def render(source_ids: str, port: int, *, perp: bool = False) -> str:
    ids = source_ids.split(',')
    if not ids or any(not re.fullmatch(r'[a-zA-Z0-9_-]{1,128}', item) for item in ids):
        raise ValueError('source IDs must be a comma-separated explicit account scope')
    if len(set(ids)) != len(ids) or not 1 <= port <= 65535:
        raise ValueError('duplicate source IDs or invalid port')
    template = Path(__file__).resolve().parents[1] / 'config/nginx/cta_factor_config.conf.template'
    result = template.read_text().replace('__CTA_CONFIG_SOURCE_IDS__', ','.join(ids)).replace('__CTA_CONFIG_PORT__', str(port))
    if perp:
        page = template.with_name('cta_perp.conf.template').read_text()
        for profile, (source, local) in PERP.items():
            if port == local:
                raise ValueError('Perp requires independent loopback ports')
            result += '\n' + page.replace('__PROFILE__', profile).replace('__SOURCE__', source).replace('__PORT__', str(local))
        # A stale tab must never submit a previous configuration to the new editor.
        for old in ('perp01', 'perp02', 'top6'):
            result += f'\nlocation ^~ /cta/cta-{old}/ {{ return 410; }}\n'
    return result

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-ids', required=True)
    parser.add_argument('--port', type=int, default=19220)
    parser.add_argument('--perp', action='store_true', help='serve the account-scoped Perp editors')
    args = parser.parse_args()
    print(render(args.source_ids, args.port, perp=args.perp), end='')
