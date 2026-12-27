"""Exchange-side fill facts, including time filtering and canonical contract quantities."""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from trial_fills import read_fills


class ExecutionFacts(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        plan = {
            "run": 10,
            "plan": {
                "assets": [
                    {
                        "symbol": "COPPERUSDT",
                        "base_atoms_per_lot": 1000000,
                        "contracts": [
                            {"native_atoms_per_lot": n}
                            for n in [1000000, 100000000, 1000000]
                        ],
                    }
                ]
            },
            "mapping": [{"asset": "COPPER"}],
        }
        (self.path / "session.json").write_text(json.dumps(plan))
        rows = [
            dict(
                event="intent",
                delivered=True,
                intent=dict(
                    key=dict(
                        source=3,
                        run=10,
                        asset=0,
                        action="place",
                        venue=i,
                        order=i + 5,
                        decision=i + 1,
                        side=-1 if i == 2 else 1,
                    )
                ),
            )
            for i in range(3)
        ]
        rows.append(
            dict(mode="trial", trading=True, start=5000000, ended=6000000, run=10)
        )
        (self.path / "trial.jsonl").write_text(
            "".join(json.dumps(r) + "\n" for r in rows)
        )
        self.data = dict(
            bg={
                "list": [
                    dict(
                        category="USDT-FUTURES",
                        symbol="COPPERUSDT",
                        feeDetail=[dict(feeCoin="USDT", fee="-0.01")],
                        clientOid="5",
                        execId="a",
                        side="buy",
                        execQty="0.02",
                        execPrice="200",
                        tradeScope="maker",
                        createdTime="5300",
                    )
                ]
            },
            gate=[
                dict(create_time="1", contract="OUTSIDE"),
                dict(
                    create_time="5.4",
                    contract="XCU_USDT",
                    id=23,
                    text="t-6",
                    order_id=234,
                    size="2",
                    price="200",
                    fee="0.01",
                    role="taker",
                ),
            ],
            rx=dict(
                page=1,
                pageNum=1,
                totalSize=1,
                list=[
                    dict(
                        exchangeType="BINANCE",
                        portfolioId="test",
                        businessType="PERP",
                        fee="0",
                        rebate="0.02",
                        rebateCoin="USDT",
                        clientOrderId="7",
                        orderId="q",
                        transactionId="e",
                        side="SELL",
                        sym="BINANCE_PERP_COPPER_USDT",
                        quantity="0.04",
                        price="201",
                        execType="MAKER",
                        createAt=5500,
                    )
                ],
            ),
        )

    def run_read(self):
        urls = {}
        with patch.dict(os.environ, LTP_PORTFOLIO_ID="test"):
            return read_fills(
                self.path,
                {"ENDPOINTS": urls, "get": lambda key: self.data[urls[key][0]]},
            )

    def test_each_venue(self):
        rows = self.run_read()
        self.assertEqual([r["qty"] for r in rows], ["0.02", "0.02", "0.04"])
        self.assertEqual([r["rebate"] for r in rows], ["0.01", "0", "0.02"])
        self.assertTrue(all("order" not in r for r in rows))

    def test_reject_wrong_owner(self):
        self.data["gate"][1]["text"] = "t-3"
        with self.assertRaisesRegex(ValueError, "unowned"):
            self.run_read()

    def test_reject_incomplete_page(self):
        self.data["rx"]["totalSize"] = 3
        with self.assertRaisesRegex(ValueError, "pagination"):
            self.run_read()

    def test_reject_duplicate_trade(self):
        self.data["bg"]["list"] *= 2
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.run_read()


if __name__ == "__main__":
    unittest.main()
