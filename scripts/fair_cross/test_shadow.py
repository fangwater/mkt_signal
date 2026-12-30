"""Synthetic protocol tests. Only the isolated pre_trade replay subcommand is allowed."""

import json
import os
import struct
import subprocess
import unittest
from pathlib import Path

from shadow_account import verify
from shadow_plan import build, frame, instrument, rx_small_ioc, trial_budget

HERE = Path(__file__).resolve().parent
BIN = os.environ.get("PRE_TRADE_BIN", HERE.parents[1] / "target/release/pre_trade")


class TestShadow(unittest.TestCase):
    def test_rx_small_ioc_matches_only_verified_contract(self):
        spec = dict(
            sym="BINANCE_PERP_XAU_USDT", originalSymbol="XAUUSDT", contractSize="1",
            lotSize="0.001", minSize="0.0010", tickSize="0.010", minNotional="5",
        )
        self.assertEqual(rx_small_ioc(spec), "long")
        gate = dict(name="XAU_USDT", status="trading", is_pre_market=False,
                    in_delisting=False, quanto_multiplier="0.0001", order_size_min=1,
                    enable_decimal=False, order_size_max=100000, order_price_round="0.01",
                    mark_price="3605.22", maintenance_rate=0.05)
        asset, ticks = instrument(
            dict(asset="XAU", bn="XAUUSDT", gate=gate["name"], gate_size="0.0001"),
            ({}, {gate["name"]: gate}, {spec["sym"]: dict(spec, state="live", maxLimitSize=100)}),
            dict(gate={"symbol": gate["name"]}, binance_rx={"symbol": spec["sym"]}),
            trial_budget(), 1, 2,
        )
        self.assertEqual((asset["rx_small_ioc"], ticks[2]), ("long", 0.01))
        self.assertEqual(asset["contracts"][2]["min_lots"], 10)
        self.assertEqual(asset["contracts"][2]["min_notional"], 5.0)
        for k, v in dict(
            sym="BINANCE_PERP_XAG_USDT", originalSymbol="GOLDUSDT", contractSize="10",
            lotSize="0.0001", minSize="0.002", tickSize="0.1", minNotional="10",
        ).items():
            with self.subTest(field=k):
                self.assertEqual(rx_small_ioc({**spec, k: v}), "disabled")

    def setUp(self):
        self.tape = [
            json.loads(s) for s in (HERE / "sizing_tape.jsonl").read_text().splitlines()
        ][:4]
        self.t = self.tape[0]["now_us"]

    def append(self, dt, event, **values):
        self.tape.append({"now_us": self.t + dt, "input": dict(event=event, **values)})

    def play(self, ok=True):
        p = subprocess.run(
            [
                BIN,
                "--fair-cross",
                "replay",
                "--plan",
                HERE / "sizing_plan.json",
                "--tape",
                "/dev/stdin",
                "--run-id",
                "991",
            ],
            check=False,
            input="".join(json.dumps(r) + "\n" for r in self.tape),
            text=True,
            capture_output=True,
            env={"TZ": "UTC"},
            timeout=15,
        )
        self.assertEqual(p.returncode == 0, ok, p.stderr)
        return [json.loads(r) for r in p.stdout.splitlines()]

    def test_lost_cancel(self):
        self.check_reconcile(False)

    def test_duplicate_private_terminal(self):
        self.check_reconcile(True)

    def check_reconcile(self, private):
        self.append(40000, "protect")
        self.append(140000, "clock")
        # 订单号由现有 OrderManager 生成，每次启动独立。仅匹配本次发出的查询。
        with subprocess.Popen(
            [
                BIN,
                "--fair-cross",
                "replay",
                "--plan",
                HERE / "sizing_plan.json",
                "--tape",
                "/dev/stdin",
                "--run-id",
                "991",
            ],
            text=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env={"TZ": "UTC"},
        ) as proc:
            try:
                self.exchange(proc, private)
            finally:
                if proc.poll() is None:
                    proc.kill()

    def exchange(self, proc, private):
        def feed(row):
            proc.stdin.write(json.dumps(row) + "\n")
            proc.stdin.flush()
            return json.loads(proc.stdout.readline())

        f = [feed(row) for row in self.tape]
        q = f[-1]["queries"]
        self.assertEqual(len(q), 2)

        def packet(i, body=None):
            client = q[i]["client_order_id"]
            if body is None:
                report = self.tape[i + 2]["input"]
                price = report["price"]
                body = struct.pack(
                    "<dqBqBdd",
                    0.0,
                    report["exchange_id"],
                    4,
                    self.t // 1000 + 141,
                    3,
                    price,
                    price,
                )
            return (struct.pack("<Iq", q[i]["req_type"], client) + body).hex()

        if private:
            # 使用未依赖 Rust 的原生编码器，匹配本次请求的客户端订单号。
            quote = f[1]["actions"][0]["wire"]
            self.assertEqual(q[0]["venue"], "bitget")
            body = struct.pack(
                "<IBqI7sqq6B4dI",
                4001,
                7,
                self.t // 1000 + 141,
                7,
                b"XAUUSDT",
                1001,
                q[0]["client_order_id"],
                1,
                1,
                3,
                2,
                4,
                0,
                quote["price"],
                quote["native_qty"],
                0.0,
                0.0,
                0,
            )
            frame = (struct.pack("<III", 4001, 12, len(body)) + body).hex()
            for offset in (141000, 141001):
                self.append(offset, "private", frame_hex=frame)
                f.append(feed(self.tape[-1]))
            self.assertEqual(f[-1]["gross"], f[-2]["gross"])
            self.assertGreater(f[-1]["gross"], 0)
            self.assertLess(f[-1]["gross"], f[1]["gross"])
            # 私报先关单，查单与旧 ACK 随后交叉到达，任何一路不得再次释放或更新累计量。
            self.append(141002, "query_result", payload_hex=packet(0))
            duplicate = feed(self.tape[-1])
            self.assertEqual(duplicate["gross"], f[-1]["gross"])
            ack = struct.pack(
                "<IqIHiqBqdd9x",
                quote["req_type"],
                q[0]["client_order_id"],
                4,
                200,
                0,
                1001,
                1,
                self.t // 1000 + 141,
                0.0,
                quote["price"],
            )
            self.append(141003, "trade_result", payload_hex=ack.hex())
            duplicate = feed(self.tape[-1])
            self.assertEqual(duplicate["gross"], f[-1]["gross"])
            self.assertEqual(duplicate["fill_seq"], 0)
            self.append(141004, "query_result", payload_hex=packet(1))
            final = feed(self.tape[-1])
            out, err = proc.communicate(timeout=5)
            self.assertEqual((out, proc.returncode), ("", 0), err)
            self.assertEqual(
                (final["gross"], final["reconcile"], final["fill_seq"]), (0.0, False, 0)
            )
            return
        for i, marker in enumerate((b"N", b"E", None, None)):
            self.append(141000 + i, "query_result", payload_hex=packet(i % 2, marker))
            f.append(feed(self.tape[-1]))
        out, err = proc.communicate(timeout=5)
        self.assertEqual((out, proc.returncode), ("", 0), err)
        self.assertGreater(f[1]["gross"], 0.0)
        self.assertTrue(all(a["gross"] == f[1]["gross"] for a in f[2:-2]))
        self.assertGreater(f[-2]["gross"], 0.0)
        self.assertLess(f[-2]["gross"], f[1]["gross"])
        self.assertEqual(
            (f[-1]["gross"], f[-1]["reconcile"], f[-1]["fill_seq"]), (0.0, False, 0)
        )

    def test_invalid_private(self):
        self.append(40000, "private", frame_hex="001122")
        self.play(False)

    def test_trial_budget_has_independent_slice_and_no_authorization(self):
        cfg = trial_budget()
        limits = cfg["limits"]
        self.assertEqual(
            limits["capital"] * limits["entry_fraction"] * limits["slice_fraction"],
            45.0,
        )
        self.assertEqual(cfg["synthetic_contract"]["im_rate"], 1.0)
        self.assertEqual(cfg["synthetic_contract"]["mm_rate"], 1.0)
        self.assertNotIn("accounts", cfg)
        self.assertNotIn("run", cfg)
        baseline = json.loads((HERE / "sizing_reference.json").read_text())
        self.assertEqual(baseline["limits"]["slice_fraction"], 0.25)
        with self.assertRaisesRegex(ValueError, "cannot be overridden"):
            build("", {}, {}, {}, [], baseline, trial=True)

    def test_expiry(self):
        balances = [
            {"venue": v, "equity": 2000, "collateral": 1900, "available": 1800}
            for v in ("bitget", "gate", "binance_rx")
        ]
        data = {
            "kind": "flat_shadow",
            "observed_us": self.t,
            "started_us": self.t - 1000000,
            "gate_refresh_us": self.t - 2000000,
            "accounts": balances,
        }
        f = frame(data, 60000000)
        self.assertEqual(f["valid_until_us"], self.t + 58000000)
        self.assertEqual(f["accounts"][0]["available"], 1800)
        with self.assertRaises(ValueError):
            frame(data, 60000001)
        with self.assertRaises(ValueError):
            frame(dict(data, gate_refresh_us=self.t + 1), 60000000)
        with self.assertRaises(ValueError):
            frame(dict(data, kind="observer"), 60000000)

    def test_bitget_rejects_open_orders(self):
        rows = {
            "bg_mode": {"accountMode": "unified", "holdMode": "one_way_mode"},
            "bg_account": {},
            "bg_pos": {"list": None},
            "bg_orders": {"list": [{}]},
        }
        with self.assertRaisesRegex(ValueError, "bg_orders"):
            verify(rows, self.t, self.t - 100, "synthetic")
        rows["bg_orders"] = {"list": [], "cursor": "more"}
        with self.assertRaisesRegex(ValueError, "bg_orders"):
            verify(rows, self.t, self.t - 100, "synthetic")

    def test_bitget_rejects_conditional_orders_and_unknown_shape(self):
        rows = {
            "bg_mode": {"accountMode": "unified", "holdMode": "one_way_mode"},
            "bg_account": {},
            "bg_pos": {"list": None},
            "bg_orders": {"list": []},
        }
        for unexpected in ([{}], None, {"list": []}):
            with (
                self.subTest(value=unexpected),
                self.assertRaisesRegex(ValueError, "Bitget strategy orders"),
            ):
                verify(
                    dict(rows, bg_algo=unexpected), self.t, self.t - 100, "synthetic"
                )


if __name__ == "__main__":
    unittest.main()
