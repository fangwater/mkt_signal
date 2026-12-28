import unittest

from render_cta_factor_config_nginx import render


class SignalPanelTest(unittest.TestCase):
    def test_perp02_has_its_own_scope_and_read_only_files(self):
        default = render('binance_exec_rx01', 19220, top6=True)
        one = render('binance_exec_rx01', 19220, top6=True, perp01=True)
        both = render('binance_exec_rx01', 19220, top6=True, perp01=True, perp02=True)
        self.assertNotIn('cta-perp02', one)
        self.assertTrue(both.startswith(one))
        rx03 = both[len(one):]
        self.assertEqual(default + rx03, render('binance_exec_rx01', 19220, top6=True, perp02=True))
        self.assertNotIn('perp01', rx03)
        self.assertNotIn('binance_exec_rx01', rx03)
        self.assertIn('X-CTA-Source-ID "binance_exec_rx03";', rx03)
        self.assertIn('X-CTA-Access configure;', rx03)
        self.assertIn('/cta-perp02/data/cta_perp02/signals.json;', rx03)
        self.assertEqual(rx03.count('auth_request /manager-auth/cta-perp02;'), 2)
        self.assertEqual(rx03.count('limit_except GET { deny all; }'), 2)
        self.assertIn('location ^~ /cta/cta-perp02/ { return 404; }', rx03)


if __name__ == '__main__':
    unittest.main()
