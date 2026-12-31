import importlib.util
import sys
import unittest
from decimal import Decimal as D
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "flatten_gate_pm.py"
spec = importlib.util.spec_from_file_location("flatten_gate_pm", SCRIPT)
mod = importlib.util.module_from_spec(spec)
assert spec.loader is not None
sys.modules[spec.name] = mod
spec.loader.exec_module(mod)


def plan(available="0", borrowed="0"):
    symbol_spec = mod.SymbolSpec(
        symbol="KOMAUSDT", asset="KOMA", spot_pair="KOMA_USDT", futures_contract="KOMA_USDT",
        futures_contract_available=True, spot_amount_step=D(1), spot_min_base_amount=D(1),
        spot_min_quote_amount=D(3), spot_price_step=D("0.000001"), futures_contract_size=D(10),
        futures_step_contracts=D(1), futures_min_contracts=D(1),
    )
    out = mod.plan_symbol(
        mod.SymbolState(symbol_spec, D(available), D(available) - D(borrowed), D(borrowed), D(0), D(0)),
        "clear",
    )
    out.reference_price = D("0.01")
    return out


class TestMinQuoteAmount(unittest.TestCase):
    def test_skips_sell_below_minimum(self):
        p = plan(available="172.7")
        mod.skip_below_min_quote(p, D("0.01"), D("0.01"))
        self.assertEqual(p.selldown_amt, 0)
        self.assertIn("min_quote_amount", p.selldown_skip_reason)
        self.assertIsNone(mod.execute_selldown(p, "", "").ok)

    def test_skips_buyback_below_minimum(self):
        p = plan(borrowed="172.7")
        mod.skip_below_min_quote(p, D("0.01"), D("0.01"))
        self.assertEqual(p.buyback_amt, 0)
        self.assertIsNone(mod.execute_buyback(p, "", "").ok)

    def test_keeps_order_at_minimum(self):
        p = plan(available="300")
        mod.skip_below_min_quote(p, D("0.01"), D("0.01"))
        self.assertEqual(p.selldown_amt, 300)

    def test_chunk_absorbs_unorderable_remainder(self):
        p = plan(available="20200")  # 202U: capping at 200U would strand 2U
        mod.apply_chunk_cap(p, D(200))
        self.assertEqual(p.selldown_amt, 20200)
        self.assertFalse(p.capped)

    def test_chunk_still_caps_large_position(self):
        p = plan(available="50000")
        mod.apply_chunk_cap(p, D(200))
        self.assertEqual(p.selldown_amt, 20000)
        self.assertTrue(p.capped)


if __name__ == "__main__":
    unittest.main()
