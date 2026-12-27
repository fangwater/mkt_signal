"""Synthetic four-leg cycle with partial account updates and real wire layout."""

import unittest
from attribution import KEY, unpack
from pair_ledger import audit
from decimal import Decimal as D


def sample(hard=False, rx_ioc=None):
    session = dict(
        run=7,
        plan=dict(
            assets=[
                dict(
                    symbol="DEMOUSDT",
                    contracts=[dict(funding=dict(next_us=30000000))] * 3,
                )
            ]
        ),
    )
    rows = []
    fills = []
    base = [0] * 3
    for i, (v, s, leg, price) in enumerate(
        [
            (0, 1, "build", "99.98"),
            (2, -1, "hedge_open", "100"),
            (0, -1, "unwind", "100.03"),
            (2, 1, "hedge_close", "100.02"),
        ],
        1,
    ):
        closing = i > 2
        if closing and hard:
            leg = "emergency_reduce"
        role = 3 if (hard and closing) or (i == 2 and rx_ioc) else 1 if v == 0 else 2
        r = {1: 11, 2: 12, 3: 13}[role]
        ts = i * 1000000
        raw = KEY.pack(
            b"FCK\0", 1, v, s, role, 7, i, i + 10, i, ts, 1, 0, r, 3, 1 << r, 1
        )
        key = unpack(raw)
        pair = dict(
            action=leg,
            required_bp=0.4,
            utilization=0.6 if closing else 0.0,
            capacity=40,
            occupied=24 if closing else 0,
            signal_cap=30,
            funding_cost_bp=0,
        )
        rows.append(
            dict(
                event="intent",
                from_key=raw.hex(),
                delivered=True,
                evidence=dict(online_terms_bp=[0.05] * 14),
                intent=dict(
                    key=key,
                    price=float(price),
                    test=dict(local_bp=2, hedge_bp=1.2),
                    sizing=dict(
                        reduce_only=closing, anchor_reduce_only=closing and not v
                    ),
                    pair=pair,
                    hedge_review={"trigger": rx_ioc} if i == 2 and rx_ioc else None,
                ),
            )
        )
        base[v] += s * 40000000
        rows.append(dict(event="private", venue=v, seq=i, order=i + 10))
        rows.append(
            dict(
                event="inventory",
                venue=v,
                asset=0,
                seq=i,
                base_atoms=base.copy(),
                net_atoms=sum(base),
                paired_atoms=min(abs(base[0]), abs(base[2])),
                decision=i,
                via_query=False,
                at=ts + 1100,
            )
        )
        fills.append(
            dict(
                opened_by=i,
                symbol="DEMOUSDT",
                venue=v,
                time_ms=ts // 1000 + 1,
                charge="0.001" if role == 3 else "0",
                rebate="0.0001" if role == 1 else "0",
                liquidity="taker" if role == 3 else "maker",
                qty="0.4",
                side=s,
                price=price,
            )
        )
    rows.append(
        dict(
            mode="trial",
            run=7,
            trading=True,
            start=200000,
            ended=5000000,
            complete=True,
            filled_increments=4,
            flat_local=True,
            requires_query=False,
            counts=dict(
                place=[2, 0, 2], amend=[0] * 3, cancel=[0] * 3, errors=0, pair_frames=0
            ),
        )
    )
    return session, rows, fills


class Audit(unittest.TestCase):
    def test_round_trip_and_split(self):
        s, e, f = sample()
        f[0]["qty"] = "0.1"
        f.insert(1, {**f[0], "qty": "0.3", "rebate": "0"})
        c = audit(s, e, f)["cycles"][0]
        self.assertEqual(c["status"], "natural")
        self.assertEqual(D(c["net"]), D("0.0122"))
        self.assertEqual(c["curve"][1]["paired_atoms"], 40000000)
        self.assertEqual(len(c["curve"]), 4)

    def test_hard_exit_separate(self):
        c = audit(*sample(True))["cycles"][0]
        self.assertEqual(c["status"], "emergency")
        self.assertEqual(D(c["other"]), D("0.004"))

    def test_rx_risk_ioc_is_not_an_economic_roundtrip(self):
        for trigger in ("account_window", "giveback", "adverse_fair", "pair_edge"):
            with self.subTest(trigger=trigger):
                c = audit(*sample(rx_ioc=trigger))["cycles"][0]
                self.assertEqual(c["rx_ioc"], [trigger])
                self.assertEqual(
                    c["status"], "natural" if trigger == "pair_edge" else "protected"
                )
                self.assertEqual(D(c["net"]), D("0.0112"))
                self.assertTrue(c["paired"])
                self.assertFalse(c["emergency"])

    def test_bad_evidence_rejected(self):
        for k in (
            "duplicate",
            "missing",
            "mask",
            "seq",
            "mix",
            "side",
            "identity",
            "liquidity",
            "reduce",
        ):
            with self.subTest(case=k), self.assertRaises(ValueError):
                s, e, f = sample()
                if k == "duplicate":
                    f.append(f[0])
                if k == "missing":
                    f.pop()
                if k == "mask":
                    e[0]["intent"]["key"]["primary"] = "risk_stop"
                if k == "seq":
                    e[2]["seq"] += 1
                if k == "mix":
                    e[2]["base_atoms"][2] = 1
                if k == "side":
                    f[0]["side"] = -1
                if k == "identity":
                    f[1]["symbol"] = "OTHER"
                if k == "liquidity":
                    f[0]["liquidity"] = "taker"
                if k == "reduce":
                    e[-4]["intent"]["sizing"]["reduce_only"] = False
                audit(s, e, f)

    def test_open_inventory_and_unknown_funding(self):
        s, e, f = sample()
        s["plan"]["assets"][0]["contracts"][0]["funding"]["next_us"] = 2000000
        self.assertIsNone(audit(s, e, f)["cycles"][0]["net"])
        e[-1].update(flat_local=False, filled_increments=2)
        c = audit(s, e[:6] + e[-1:], f[:2])["cycles"][0]
        self.assertEqual(c["status"], "open")
        self.assertIsNone(c["gross"])

    def test_no_orders(self):
        s, e, f = sample()
        e[-1]["filled_increments"] = 0
        self.assertEqual(audit(s, e[-1:], [])["cycles"], [])


if __name__ == "__main__":
    unittest.main()
