#!/usr/bin/env python3
"""Print RX03's three unchanged symbol portfolios from the canonical S41 book."""
import json
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[1] / 'config/cta_perp01/s41_symbol_deploy.json'
COUNTS = {'BTCUSDT': 89, 'ETHUSDT': 14, 'SOLUSDT': 37}


def render(source: dict) -> dict:
    portfolios = {}
    for symbol, count in COUNTS.items():
        rules = source['组合'][symbol]
        if source['标的'].count(symbol) != 1 or rules['条数'] != count or len(rules['因子']) != count:
            raise ValueError(f'unexpected S41 coverage for {symbol}')
        portfolios[symbol] = rules
    return {
        **source,
        '用法': source['用法'].replace('十八个品种', '三个品种'),
        '标的': list(portfolios),
        '组合': portfolios,
    }


if __name__ == '__main__':
    print(json.dumps(render(json.loads(SOURCE.read_text())), ensure_ascii=False, indent=2))
