import json
import tomllib
import unittest
from pathlib import Path

from render_cta_perp02_book import SOURCE, render


class Perp02Test(unittest.TestCase):
    def test_exact_s41_subset(self):
        original = json.loads(SOURCE.read_text())
        subset = render(original)
        self.assertEqual(subset['标的'], ['BTCUSDT', 'ETHUSDT', 'SOLUSDT'])
        self.assertEqual(subset['组合'], {s: original['组合'][s] for s in subset['标的']})
        self.assertEqual([len(r['因子']) for r in subset['组合'].values()], [89, 14, 37])
        self.assertEqual(len(original['组合']), 18)
        original['组合']['BTCUSDT']['因子'].pop()
        with self.assertRaises(ValueError):
            render(original)

    def test_signal_only_config(self):
        root = Path(__file__).resolve().parents[1] / 'config'
        one, two = (tomllib.loads((root / name / f'{name}.toml').read_text())
                    for name in ['cta_perp01', 'cta_perp02'])
        self.assertEqual(two['strategy_name'], 'cta-perp02-bn-pos')
        self.assertEqual(two['history_days'], 176)
        self.assertEqual(two['history_dir'], '../data/cta_perp02')
        self.assertTrue(two['signal_only'])
        self.assertEqual(two['position'], dict(enabled=False, max_pos_u=0, min_change_u=0))
        for key in ('client_id', 'group_id'):
            self.assertNotEqual(two['kafka'][key], one['kafka'][key])


if __name__ == '__main__':
    unittest.main()
