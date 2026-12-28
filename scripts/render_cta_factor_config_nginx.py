#!/usr/bin/env python3
"""Render the unified CTA config gateway. Printing only; never installs/reloads."""
import argparse
from pathlib import Path
import re

def render(source_ids: str, port: int, *, top6: bool = False, perp01: bool = False,
           perp02: bool = False) -> str:
    ids = source_ids.split(',')
    if not ids or any(not re.fullmatch(r'[a-zA-Z0-9_-]{1,128}', item) for item in ids):
        raise ValueError('source IDs must be a comma-separated explicit account scope')
    if len(set(ids)) != len(ids) or not 1 <= port <= 65535:
        raise ValueError('duplicate source IDs or invalid port')
    template = Path(__file__).resolve().parents[1] / 'config/nginx/cta_factor_config.conf.template'
    result = template.read_text().replace('__CTA_CONFIG_SOURCE_IDS__', ','.join(ids)).replace('__CTA_CONFIG_PORT__', str(port))
    if top6:
        if port == 19226:
            raise ValueError('Top6 requires a separate loopback port')
        result += '\n' + template.with_name('cta_top6.conf').read_text()
    # Panel access always uses a single account, independent of Prep's shared scope.
    for enabled, panel, account, source in (
        (perp01, 'perp01', 'RX01', 'binance_exec_rx01'),
        (perp02, 'perp02', 'RX03', 'binance_exec_rx03'),
    ):
        if enabled:
            page = template.with_name('cta_perp.conf.template').read_text()
            result += '\n' + page.replace('__PANEL__', panel).replace('__ACCOUNT__', account).replace('__SOURCE__', source)
    return result

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-ids', required=True)
    parser.add_argument('--port', type=int, default=19220)
    parser.add_argument('--top6', action='store_true', help='add the separate jp-meta RX02 Top6 panel')
    parser.add_argument('--perp01', action='store_true', help='add the read-only jp-meta RX01 monitor')
    parser.add_argument('--perp02', action='store_true', help='add the read-only jp-meta RX03 monitor')
    args = parser.parse_args()
    print(render(args.source_ids, args.port, top6=args.top6, perp01=args.perp01, perp02=args.perp02), end='')
