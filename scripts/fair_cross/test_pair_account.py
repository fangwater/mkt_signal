"""Synthetic single-owner inventory attestations, with no network or credentials."""

import unittest
from shadow_account import inventory, verified_balances, rx_active


def contract(unit):
    return dict(native_atoms_per_lot=unit, native_step_atoms=unit, enabled=True)


class AccountProof(unittest.TestCase):
    def setUp(self):
        self.plan = dict(
            plan=dict(
                assets=[
                    dict(
                        symbol="COPPERUSDT",
                        base_atoms_per_lot=1000000,
                        contracts=[contract(u) for u in (1000000, 100000000, 1000000)],
                    )
                ]
            )
        )
        self.balances = dict(
            bg_mode=dict(accountMode="unified", holdMode="one_way_mode"),
            bg_account=dict(
                assets=[dict(loan=0, debt=0, locked=0)],
                accountEquity=2000,
                effEquity=2000,
                positionValue=0,
                imr=0,
                mmr=0,
            ),
            bg_pos=dict(list=None),
            bg_orders=dict(list=[]),
            bg_algo=[],
            gt_mode=dict(position_mode="single", in_dual_mode=False),
            gt_account=dict(
                mode="multi_currency",
                locked=False,
                refresh_time=30000,
                unified_account_total_liab=0,
                total_initial_margin=10,
                total_maintenance_margin=1,
                unified_account_total_equity=2000,
                total_margin_balance=1999,
                total_available_margin=1989,
            ),
            gt_orders=[],
            gt_algo=[],
            gt_pos=[dict(contract="XCU_USDT", mode="single", size=2)],
            rx_account=[
                dict(
                    exchangeType="BINANCE",
                    portfolioId="test",
                    accountStatus="NORMAL",
                    positionMode="NET",
                    debtMargin=0,
                    frozenMargin=10,
                    positionValue=20,
                    maintainMargin=1,
                    uniMMR=100,
                    perpMargin=10,
                    equity=2000,
                    validMargin=1999,
                    availableMargin=1989,
                )
            ],
            rx_pos=[
                dict(
                    portfolioId="test",
                    positionSide="NET",
                    exchangeType="BINANCE",
                    sym="BINANCE_PERP_COPPER_USDT",
                    positionQty="-0.02",
                    positionMargin=10,
                    positionMM=1,
                    positionValue=20,
                )
            ],
            rx_orders=dict(totalSize=0, list=[], page=1),
            rx_algo=dict(totalSize=0, list=[], page=1),
        )

    def attest(self, plan=None):
        return verified_balances(self.balances, 30000100, 30000000, "test", plan)

    def test_rx_zero_stub_requires_full_zero_proof(self):
        row = dict(
            portfolioId="test",
            sym="BINANCE_PERP_SOXS_USDT",
            positionSide="NONE",
            positionQty="0",
            positionMM="0",
            positionMargin="0",
            positionValue=0,
            unrealizedPNL=0,
            tpslOrder=[],
        )
        self.assertEqual(rx_active([row], "test"), [])
        for k, v in [
            ("positionQty", "0.1"),
            ("positionMM", "0.01"),
            ("positionMargin", 1),
            ("positionValue", 1),
            ("unrealizedPNL", "-1"),
            ("positionSide", "LONG"),
            ("portfolioId", "other"),
            ("sym", "BYBIT_PERP_SOXS_USDT"),
            ("tpslOrder", [{}]),
        ]:
            changed = {**row, k: v}
            if k == "positionQty":
                self.assertEqual(rx_active([changed], "test"), [changed])
            else:
                with self.assertRaises(ValueError):
                    rx_active([changed], "test")
        with self.assertRaises(ValueError):
            rx_active([row, row], "test")
        self.balances["rx_pos"][0].pop("exchangeType")
        self.balances["rx_pos"].append(row)
        self.assertEqual(
            self.attest(self.plan)["pair"]["base_atoms"], [0, 2000000, -2000000]
        )

    def test_unified_im_lag_can_never_authorize_flat(self):
        b = self.balances
        b["gt_pos"] = []
        b["gt_mode"].update(position_margin=0, order_margin=0)
        b["gt_account"].update(total_initial_margin=0.5, total_maintenance_margin=0)
        with self.assertRaisesRegex(ValueError, "initial margin pending"):
            self.attest()
        b["gt_mode"]["order_margin"] = 0.5
        with self.assertRaisesRegex(ValueError, "Gate exposure"):
            self.attest()

    def test_cannot_boot_or_finish_with_positions(self):
        with self.assertRaises(ValueError):
            self.attest()
        p = self.attest(self.plan)["pair"]
        self.assertEqual(p["base_atoms"], [0, 2000000, -2000000])
        self.assertEqual(p["maintenance"], [0, 1, 1])

    def test_bitget_short_requires_positive_quantity(self):
        b = self.balances
        b["gt_pos"] = []
        b["gt_account"].update(total_initial_margin=0, total_maintenance_margin=0)
        b["bg_pos"]["list"] = [
            dict(
                symbol="COPPERUSDT",
                category="USDT-FUTURES",
                posSide="short",
                qty="0.02",
            )
        ]
        b["bg_account"].update(imr=10, mmr=1, positionValue=20)
        b["rx_pos"][0]["positionQty"] = "0.02"
        self.assertEqual(
            self.attest(self.plan)["pair"]["base_atoms"], [-2000000, 0, 2000000]
        )
        b["bg_pos"]["list"][0]["qty"] = "-0.02"
        with self.assertRaises(ValueError):
            self.attest(self.plan)

    def test_mismatch_or_unknown_scope_fails_closed(self):
        for k, v in (
            ("portfolioId", "other"),
            ("positionSide", "LONG"),
            ("positionQty", "0.02"),
            ("positionQty", "-0.01"),
            ("positionQty", "-0.025"),
            ("sym", "X"),
        ):
            with self.subTest(k=k, v=v), self.assertRaises(ValueError):
                inventory(
                    {**self.balances, "rx_pos": [{**self.balances["rx_pos"][0], k: v}]},
                    self.plan,
                    "test",
                )

    def test_only_an_exact_perp_hold_can_confirm_a_pair(self):
        account = self.balances["rx_account"][0]
        pos = self.balances["rx_pos"][0]
        amount = "4.903826205963176799333816"
        account.update(perpMargin=amount, frozenMargin=amount)
        pos.update(positionMargin="4.907379148466666666", positionMM="0.294442748908")
        self.assertEqual(
            self.attest(self.plan)["pair"]["base_atoms"], [0, 2000000, -2000000]
        )
        for bad in ("0", "-1", "4.903826205963176799333817"):
            account["frozenMargin"] = bad
            with self.assertRaisesRegex(ValueError, "RX exposure"):
                self.attest(self.plan)
        account["frozenMargin"] = amount
        for field in ("positionMM", "positionMargin", "positionValue"):
            original = pos[field]
            pos[field] = "0"
            with self.assertRaisesRegex(ValueError, "margin evidence"):
                self.attest(self.plan)
            pos[field] = original
        for field in ("rx_orders", "rx_algo"):
            self.balances[field]["totalSize"] = 1
            with self.assertRaisesRegex(ValueError, field):
                self.attest(self.plan)
            self.balances[field]["totalSize"] = 0

    def test_no_pair_audit_with_outstanding_or_low_margin(self):
        for key in ("gt_orders", "bg_algo", "gt_algo"):
            self.balances[key] = [{}]
            with self.assertRaises(ValueError):
                self.attest(self.plan)
            self.balances[key] = []
        self.balances["rx_account"][0]["uniMMR"] = 2
        with self.assertRaises(ValueError):
            self.attest(self.plan)


if __name__ == "__main__":
    unittest.main()
