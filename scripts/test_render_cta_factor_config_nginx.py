import unittest

from render_cta_factor_config_nginx import PERP, render


class PerpEditorTest(unittest.TestCase):
    def test_separate_editor_scopes_and_common_write_guards(self):
        default = render('binance_exec_rx01', 19220)
        result = render('binance_exec_rx01', 19220, perp=True)
        self.assertTrue(result.startswith(default))
        self.assertEqual(len({v[0] for v in PERP.values()}), 3)
        self.assertEqual(len({v[1] for v in PERP.values()}), 3)
        for profile, (source, port) in PERP.items():
            with self.assertRaises(ValueError):
                render('binance_exec_rx01', port, perp=True)
            editor = result.split(f'location ^~ /cta/cta-perp-{profile}/config/ {{')[1].split('\n#')[0]
            self.assertIn(f'auth_request /manager-auth/cta-perp-{profile};', editor)
            self.assertIn(f'proxy_pass http://127.0.0.1:{port}/;', editor)
            self.assertIn(f'X-CTA-Source-ID "{source}";', editor)
            self.assertIn('X-CTA-Access configure;', editor)
            self.assertIn('if ($perp_request_origin != $perp_origin) { return 403; }', editor)
        for old in ('perp01', 'perp02', 'top6'):
            self.assertIn(f'location ^~ /cta/cta-{old}/ {{ return 410; }}', result)
        self.assertNotIn('signals.json', result)
        self.assertNotIn('__PROFILE__', result)


if __name__ == '__main__':
    unittest.main()
