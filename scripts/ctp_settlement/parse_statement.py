"""Normalize a Chuangyuan CNY MTM statement after verifying its printed account and date."""

from decimal import Decimal, InvalidOperation
import hashlib
import re

VENUES = {
    "上期所": "SHFE",
    "能源中心": "INE",
    "中金所": "CFFEX",
    "大商所": "DCE",
    "郑商所": "CZCE",
    "广期所": "GFEX",
}
OFFSETS = {
    "开": "open",
    "平": "close",
    "平今": "close_today",
    "平昨": "close_yesterday",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def money(value):
    try:
        amount = Decimal(value.replace(",", "")) * 100
    except InvalidOperation:
        raise ValueError("invalid statement amount") from None
    require(
        amount.is_finite() and amount == amount.to_integral_value(),
        "non-cent statement amount",
    )
    return int(amount)


def parse_statement(raw, investor, day, source):
    lines = [line.strip() for line in raw.decode("gb18030").splitlines()]
    require(lines and lines[0] == "创元期货经纪有限公司", "wrong broker")
    require(
        any("Settlement Statement(MTM)" in v for v in lines), "wrong statement type"
    )
    require(
        any(
            re.search(r"Client ID\s*[:：]\s*" + re.escape(investor) + r"(?:\s|$)", v)
            for v in lines
        ),
        "wrong investor",
    )
    require(
        any(re.fullmatch(r"日期\s+Date\s*[:：]\s*" + day, v) for v in lines),
        "wrong trading day",
    )
    require(any("人民币" in v or "CNY" in v for v in lines), "wrong currency")

    def scalar(label):
        values = [
            m.group(1)
            for v in lines
            if (m := re.search(re.escape(label) + r"\s*[:：]\s*(-?[\d,.]+)", v))
        ]
        require(len(values) == 1, "missing or duplicate " + label)
        return money(values[0])

    headers = {
        "出入金明细 Deposit/Withdrawal": "cash",
        "成交记录 Transaction Record": "fills",
        "平仓明细 Position Closed": "closed",
        "持仓明细 Positions Detail": "positions",
        "持仓汇总 Positions": "positions",
    }
    section = None
    fees = []
    transfers = []
    seen = set()
    expected = {}
    quantities = {"cash": 0, "fills": 0}
    for line in lines:
        if line in headers:
            section = headers[line]
        if section not in quantities or not line.startswith("|"):
            continue
        row = [v.strip() for v in line.strip("|").split("|")]
        if count := re.fullmatch(r"共\s*(\d+)条", row[0]):
            expected[section] = int(count.group(1))
            section = None
            continue
        if not re.fullmatch(r"\d{8}", row[0]):
            continue
        quantities[section] += 1
        if section == "cash":
            require(
                len(row) >= 7 and row[5] == investor and row[0] == day,
                "wrong transfer identity",
            )
            kind, note = row[1], "|".join(row[6:])
            if "利息返还" in note or "[返还:利息收入]" in note:
                category = "interest"
            elif "手续费返还" in note or "减收返还" in note:
                category = "fee_rebate"
            elif (
                "银期转账" in kind + note
                or "银期转帐" in kind + note
                or "资金银行返回码[000]返回信息[交易成功]" in note
            ):
                category = "capital"
            else:
                category = "unclassified"
            transfers.append(
                dict(kind=category, deposit=money(row[2]), withdrawal=money(row[3]))
            )
        else:
            require(len(row) == 17 and row[16] == investor, "wrong fill account")
            require(
                row[2] in VENUES and row[6] in ("买", "卖") and row[11] in OFFSETS,
                "unsupported settlement fill",
            )
            venue = VENUES[row[2]]
            tid = row[15].strip()
            if tid.isascii() and tid.isdigit():
                tid = str(int(tid))
            side = "buy" if row[6] == "买" else "sell"
            key = (venue, row[5], tid, side)
            require(tid and key not in seen, "duplicate settlement fill")
            seen.add(key)
            fees.append(
                dict(
                    venue=venue,
                    symbol=row[5],
                    trade_id=tid,
                    side=side,
                    offset=OFFSETS[row[11]],
                    price=float(row[8].replace(",", "")),
                    lots=int(row[9]),
                    fee=money(row[12]),
                )
            )
    require(
        all(expected.get(k, 0) == n for k, n in quantities.items()),
        "incomplete statement detail rows",
    )
    names = {
        "opening": "Balance B/F",
        "closing": "Balance C/F",
        "equity": "Client Equity",
        "net_cash": "Deposit/Withdrawal",
        "close_pnl": "Realized P/L",
        "position_pnl": "MTM P/L",
        "commission": "Commission",
        "margin": "Margin Occupied",
        "available": "Fund Avail.",
    }
    amounts = {k: scalar(v) for k, v in names.items()}
    require(
        sum(x["deposit"] - x["withdrawal"] for x in transfers) == amounts["net_cash"],
        "cash total mismatch",
    )
    require(sum(x["fee"] for x in fees) == amounts["commission"], "fee total mismatch")
    require(
        amounts["opening"]
        + amounts["net_cash"]
        + amounts["close_pnl"]
        + amounts["position_pnl"]
        - amounts["commission"]
        == amounts["closing"]
        == amounts["equity"],
        "unsupported or incomplete settlement balance",
    )
    return dict(
        source_id=source,
        trading_day=day,
        currency="CNY",
        sha256=hashlib.sha256(raw).hexdigest(),
        amounts=amounts,
        transfers=transfers,
        fees=fees,
    )
