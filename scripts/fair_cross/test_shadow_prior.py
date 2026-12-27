"""时钟、共同样本及历史选择单测。所有数据均为内存中的人工示例。"""

import math
import unittest
from array import array

from shadow_prior import moments, select


def batch(*rows):
    data = array("d")
    for src, seen, mid, with_signal in rows:
        data.extend(
            (seen, src, mid, *([1.0] * 14 if with_signal else [float("nan")] * 14))
        )
    return data


class TestPrior(unittest.TestCase):
    def test_exact_endpoint_and_watermark(self):
        data = batch(
            (1000, 2000, 100, True),
            (18000, 19000, 99.99, False),
            (102000, 103000, 100.02, False),
            (103000, 104000, 130, False),
        )
        g, b, n = moments(data, 1_000_000)
        self.assertEqual((n, g[0, 0]), (1, 1.0))
        self.assertAlmostEqual(b[0, 0], 1.0e4 * math.log(100.02 / 100))
        self.assertAlmostEqual(b[0, 1], 1.0e4 * math.log(99.99 / 100))
        self.assertIsNone(moments(data[:-17], 1_000_000))
        self.assertIsNone(moments(data, 104000))

    def test_delayed_confirmation(self):
        late = batch(
            (1000, 2000, 100, True),
            (18000, 19000, 100, False),
            (102000, 103000, 101, False),
            (103000, 2102001, 105, False),
        )
        self.assertIsNone(moments(late, 5_000_000))
        late[-17] = 2102000
        _, b, _ = moments(late, 5_000_000)
        self.assertEqual(b[0, 0], 10.0)

    def test_latest_five_matching_days(self):
        asset = {"asset": "DEMO", "bn": "DEMOUSDT", "peers": [["GO", 1]]}
        days = {str(i): {"DEMO": (asset, ("gram", "cross", 1))} for i in range(1, 8)}
        days["6"] = {"DEMO": ({**asset, "peers": []}, ("gram", "cross", 1))}
        self.assertEqual([d for d, _ in select(days, "8", asset)], list("23457"))
        with self.assertRaises(ValueError):
            select(days, "7", asset)


if __name__ == "__main__":
    unittest.main()
