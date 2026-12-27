"""盘前生成 Fair Cross 逐合约费率表。只读三个私有 GET，无交易或改配入口。"""
import argparse
import json
import os
import sys
import tomllib
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path


def schedule(symbols, required, bitget, gate, rx):
    """只接受明确的普通合约费率。拒绝用钱包通用费率、RPI 或其他分组填空。"""
    def index(items):
        table = {}
        for name, item in items:
            if name in table:
                raise ValueError(f"ambiguous fee or symbol mapping for {name}")
            table[name] = item
        return table

    mapped = index((s["bn"], s) for s in symbols["assets"] if s["bn"] in required)
    bg = index((x["symbol"], x) for x in bitget)
    groups = index((s, g) for a in rx
                   if (a.get("exchangeType"), a.get("businessType")) == ("BINANCE", "PERP")
                   for g in a.get("groupList") or [] for s in g.get("symList") or [])
    out = {}
    for name, enabled in required.items():
        if not name.endswith("USDT") or name not in mapped or len(enabled) != 3:
            raise ValueError(f"unmapped {name}")
        legs = {}
        for active, (key, code, table, maker, taker) in zip(enabled, [
            ("bitget", mapped[name].get("bitget"), bg, "makerFeeRate", "takerFeeRate"),
            ("gate", mapped[name].get("gate"), gate, "maker_fee", "taker_fee"),
            ("binance_rx", "BINANCE_PERP_"+name[:-4]+"_USDT", groups, "makerFee", "takerFee")
        ], strict=True):
            if not active:
                continue
            if not code or code not in table:
                raise ValueError(f"{name} missing {key} contract fee")
            m, t = [Decimal(str(table[code][k])) * 10000 for k in (maker, taker)]
            if not (m.is_finite() and t.is_finite() and abs(m) < 10000 and 0 <= t < 10000):
                raise ValueError(f"invalid fee for {name} at {key}")
            legs[key] = dict(symbol=code, maker_fee_bp=float(m), taker_fee_bp=float(t))
        out[name] = legs
    return out


def fetch(ip):
    # 使用项目已维护的签名工具，所有路径、主机和方法固定，绝不调用清仓工具的 main。
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    import flatten_bitget_pm as bg
    import flatten_gate_pm as gt
    import neutralize_rapidx_binance as rx

    if (gt.GATE_HOST, bg.BITGET_BASE) != ("https://api.gateio.ws", "https://api.bitget.com"):
        raise ValueError("unexpected fee API host")
    env = os.environ
    client = rx.Client(ip, execute=False)
    groups = client.request("GET", "/api/v1/trading/userFeeRate")
    status, payload = bg.bitget_private("GET", "/api/v3/account/all-fee-rate",
        env["BITGET_API_KEY"], env["BITGET_API_SECRET"], env["BITGET_API_PASSPHRASE"],
        query={"category": "USDT-FUTURES"}, timeout=7)
    if status != 200:
        raise RuntimeError(f"Bitget fee HTTP {status}")
    data = json.loads(payload, parse_float=Decimal)
    if str(data.get("code")) != "00000":
        raise RuntimeError("Bitget fee request rejected")
    status, payload = gt.gate_private("GET", "/futures/usdt/fee",
        env["GATE_API_KEY"], env["GATE_API_SECRET"], timeout=7)
    if status != 200:
        raise RuntimeError(f"Gate fee HTTP {status}")
    return data["data"], json.loads(payload, parse_float=Decimal), groups


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--symbols", type=Path, required=True, help="tf_mkt/config/symbols.json")
    parser.add_argument("--engine", type=Path, required=True, help="trade_engine.toml，仅取 RX 本地绑定地址")
    parser.add_argument("--output", type=Path, required=True, help="新文件，不覆盖已有快照")
    parser.add_argument("--read-account", action="store_true", help="显式允许本次只读 GET")
    args = parser.parse_args()
    plan = json.loads(args.plan.read_text())["assets"]
    required = {a["symbol"]: [c["enabled"] for c in a["contracts"]] for a in plan}
    if not required or len(required) != len(plan):
        parser.error("empty plan or duplicate symbols")
    symbols = json.loads(args.symbols.read_text())
    if not args.read_account:
        print(f"dry run: {len(required)} assets, no credentials accessed or requests sent")
        return
    ip = tomllib.loads(args.engine.read_text())["local_ips"][0]
    result = schedule(symbols, required, *fetch(ip))
    snapshot = dict(as_of_utc=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    by_symbol=result)
    with os.fdopen(os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        json.dump(snapshot, f, indent=2, allow_nan=False)
        f.write("\n")


if __name__ == "__main__":
    main()
