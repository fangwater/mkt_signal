import json
import unittest

from check_ltp_codes import catalog
from listings import TABLE, approved, compile_rows, screen


class Listings(unittest.TestCase):
    def test_adr_cannot_be_approved_by_similar_price_or_name(self):
        home = dict(asset="JD", symbol="JDUSDT", identity="reference", v="0", listing="HK", mult="1")
        leg = dict(home, v="1", identity="price", listing="DIFFERENT")
        a = dict(asset="JD", kind="HK_EQUITY", bn="JDUSDT", bitget="JDUSDT")
        self.assertFalse(approved(a, compile_rows([home, leg]), "bitget"))
        leg.update(identity="MISMATCH", listing="same")
        self.assertFalse(approved(a, compile_rows([home, leg]), "bitget"))
        with self.assertRaises(ValueError):
            compile_rows([home, home, leg])

    def test_verified_markets_and_invalid_references(self):
        data = json.loads(TABLE.read_bytes())
        self.assertEqual(data["JD"], dict(kind="HK_EQUITY", bn="JDUSDT"))
        self.assertEqual(data["CXMT"]["bitget"], "CXMTUSDT")
        self.assertEqual(data["ZHIPU"]["bitget"], "ZHIPUUSDT")
        self.assertEqual(data["COPPER"]["bybit"], "XCUUSDT")
        self.assertNotIn("bybit", data.get("XIAOMI", {}))
        self.assertNotIn("bybit", data.get("HK1810", {}))

    def test_unverified_fee_route_cannot_become_an_order(self):
        a = dict(asset="JD", kind="HK_EQUITY", bn="JDUSDT", gate="JD_USDT", gate_size=0.1)
        b = dict(asset="AAPL", kind="EQUITY", bn="AAPLUSDT", bitget="JDUSDT",
                 gate="AAPL_USDT", gate_size=0.01)
        fees = dict(by_symbol={s: dict(gate={}, bitget={}, binance_rx={})
                               for s in ("AAPLUSDT", "JDUSDT")})
        result = screen(dict(assets=[a, b]), fees)["by_symbol"]
        self.assertNotIn("JDUSDT", result)
        self.assertEqual(set(result["AAPLUSDT"]), {"gate", "binance_rx"})
        self.assertIn("bitget", fees["by_symbol"]["AAPLUSDT"])

    def test_http_status_and_business_codes_have_different_namespaces(self):
        source = "| `400` | Error |\n## Error Codes\n| `401117` | Done |\n"
        self.assertEqual(catalog(source), ({400: "Error"}, {401117: "Done"}))
        with self.assertRaises(ValueError):
            catalog(source + "| `401117` | Duplicate |")
