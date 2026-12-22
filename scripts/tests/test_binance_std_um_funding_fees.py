#!/usr/bin/env python3
"""Income pagination must not rely on the removed `page` parameter."""
import json
from pathlib import Path
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import binance_std_um_funding_fees as fees


class IncomePaginationTest(unittest.TestCase):
    def query(self, times, *, newest_first=False, limit=10, max_pages=60):
        rows = [
            {"symbol": "BTCUSDT", "incomeType": "FUNDING_FEE", "income": "1",
             "asset": "USDT", "time": t, "tranId": i}
            for i, t in enumerate(times)
        ]

        def signed_get(*, params, **_):
            self.assertNotIn("page", params)
            hits = [r for r in rows if params["startTime"] <= r["time"] <= params["endTime"]]
            hits.sort(key=lambda r: r["time"], reverse=newest_first)
            return 200, json.dumps(hits[: params["limit"]]), {}

        with mock.patch.object(fees, "signed_get", signed_get):
            records, _, _ = fees.query_income_pages(
                base_url="", api_key="", api_secret="", start_ms=0, end_ms=9_999,
                symbol=None, limit=limit, max_pages=max_pages, recv_window=1, timeout=1,
            )
        return sorted(r.tran_id for r in records)

    def test_returns_every_record_once_in_either_order(self):
        times = [i // 4 * 97 for i in range(105)]
        expected = sorted(str(i) for i in range(105))
        self.assertEqual(self.query(times), expected)
        self.assertEqual(self.query(times, newest_first=True), expected)

    def test_incomplete_results_fail(self):
        with self.assertRaises(SystemExit):
            self.query([5] * 10)
        with self.assertRaises(SystemExit):
            self.query(range(100), max_pages=3)


if __name__ == "__main__":
    unittest.main()
