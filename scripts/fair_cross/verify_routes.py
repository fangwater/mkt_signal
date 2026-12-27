"""在本机用 pre_trade replay 逐个核验盘前启用的卫星所和 Binance RX 符号。

只取实际合约名、启用标记和费率。余额、盘口、数量、私报和交易窗口均为固定合成样例。
不打开交易 IPC，不读取密钥，不以本检查证明交易所实际会接受该数量或价格。
"""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
VENUES = ("bitget", "gate", "binance_rx")


def require(ok, error):
    if not ok:
        raise ValueError(error)


def tape(venue):
    rows = [
        json.loads(row)
        for row in (HERE / "sizing_tape.jsonl").read_text().splitlines()[:2]
    ]
    rows[1]["input"][VENUES[1 - venue]] = None
    for i, (order, state, fill) in enumerate(
        [(1, "live", 0), (1, "done", 10), (2, "done", 10)]
    ):
        rows.append(
            {
                "now_us": rows[0]["now_us"] + 20_000 + i * 10_000,
                "input": {
                    "event": "report",
                    "id": order,
                    "state": state,
                    "filled": fill,
                    "exchange_id": 100 + order,
                },
            }
        )
    return "".join(json.dumps(row) + "\n" for row in rows)


def validate_run(args, plan_path, symbol, v, fees):
    result = subprocess.run(
        [
            args.pre_trade.resolve(strict=True),
            "--fair-cross",
            "replay",
            "--plan",
            plan_path,
            "--tape",
            "/dev/stdin",
            "--run-id",
            "991",
            "--fees",
            args.fees,
        ],
        input=tape(v),
        text=True,
        check=False,
        capture_output=True,
        env={"TZ": "UTC"},
        timeout=10,
    )
    label = f"{symbol} via {VENUES[v]}"
    require(result.returncode == 0, f"{label} replay failed: {result.stderr}")
    rows = [json.loads(s) for s in result.stdout.splitlines()]
    actions = [a for row in rows for a in row["actions"]]
    require(len(rows) == 5 and len(actions) == 2, f"{label} unexpected actions")
    for a, dst, role, side in zip(actions, [v, 2], ["entry", "hedge"], [1, -1]):
        key = a["intent"]["key"]
        require(
            (key["venue"], key["role"], key["side"]) == (dst, role, side)
            and a["venue"] == ("binance" if dst == 2 else VENUES[dst])
            and a["wire"]["native_symbol"] == fees[VENUES[dst]]["symbol"]
            and a["wire"]["time_in_force"] == ["post_only", "poc", "GTX"][dst],
            f"{label} unexpected {role} packet",
        )
    terminal = rows[-1]
    positions = [0, 0, -10]
    positions[v] = 10
    require(
        not terminal["reconcile"]
        and terminal["fill_seq"] == 2
        and terminal["assets"][0]["positions"] == positions
        and not terminal["assets"][0]["orders"],
        f"{label} position mismatch",
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("plan", "fees", "pre-trade"):
        p.add_argument("--" + name, type=Path, required=True)
    args = p.parse_args()
    raw = json.loads(args.plan.read_text())
    assets = raw.get("plan", raw)["assets"]
    fees = json.loads(args.fees.read_text())["by_symbol"]
    fixture = json.loads((HERE / "sizing_plan.json").read_text())
    test_asset = fixture["assets"][0]
    checked = [set() for _ in VENUES]
    require(assets, "empty plan")
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "fixture.json"
        for asset in assets:
            symbol = asset["symbol"]
            contracts = asset["contracts"]
            require(
                len(contracts) == 3
                and contracts[2]["enabled"]
                and any(c["enabled"] for c in contracts[:2])
                and symbol not in checked[2],
                f"invalid plan route {symbol}",
            )
            test_asset["symbol"] = symbol
            for d, c in zip(test_asset["contracts"], contracts):
                d["enabled"] = c["enabled"]
            path.write_text(json.dumps(fixture))
            for v in (0, 1):
                if contracts[v]["enabled"]:
                    validate_run(args, path, symbol, v, fees[symbol])
                    checked[v].add(symbol)
                    checked[2].add(symbol)
    print(
        json.dumps(
            dict(
                synthetic=True,
                paths=len(checked[0]) + len(checked[1]),
                routes=sum(map(len, checked)),
                **{venue: len(keys) for venue, keys in zip(VENUES, checked)},
            )
        )
    )


if __name__ == "__main__":
    main()
