"""从五个先前合格日的同钟行情构建 Binance Shadow Prior。只产生文件，不连 IPC。"""

import argparse
import json
from array import array
from collections import Counter
from datetime import UTC, date, datetime, time
from pathlib import Path
from time import time_ns

import numpy as np
from attribution import NAMES, read_lines, require

DAY = 86_400_000_000
COLS = [*NAMES[:12], "peer_imbalance", "peer_move"]
HEADS = (100, 16)


def hour(text):
    t = time.fromisoformat(text)
    require(t.tzinfo is None and not t.microsecond, "use UTC HH:MM:SS")
    return ((t.hour * 60 + t.minute) * 60 + t.second) * 1_000_000


def moments(data, stop):
    """按决策钟采样。两头共用同一批起点，下一笔仅确认水位，绝不能作为标签。"""
    if not data:
        return None
    x = np.frombuffer(data, dtype=np.float64).reshape(-1, 17)
    d, t, m = x[:, :3].T
    i = np.linspace(0, len(d) - 1, min(15_000, len(d)), dtype=int)
    valid = np.isfinite(x[i, 3]) & (d[i] + 100_000 < stop)
    labels = []
    for h in HEADS:
        deadline = d[i] + h * 1000
        confirm = t.searchsorted(deadline, side="right")
        j = confirm - 1
        arrival = d[confirm.clip(max=len(t) - 1)]
        valid &= (
            (j >= i)
            & (confirm < len(t))
            & (arrival < stop)
            & (arrival <= deadline + 2_000_000)
            & (deadline - t[j] <= 500_000)
        )
        labels.append(1.0e4 * np.log(m[j] / m[i]))
    if not valid.any():
        return None
    # 输出流中的 float32 已写成最短十进制，先恢复发送精度。
    design = x[i[valid], 3:].astype(np.float32).astype(np.float64)
    y = np.column_stack(labels)[valid].clip(-10.0, 10.0)
    require(
        np.isfinite(design).all() and np.isfinite(y).all(), "non-finite training row"
    )
    return design.T @ design, design.T @ y, len(y)


def capture(root, begin, end):
    symbols = json.loads((root / "symbols.json").read_bytes())
    roster = {}
    expected = {}
    with (root / "market.log").open() as f:
        for line in f:
            if not line.startswith("{"):
                continue
            r = json.loads(line)
            i = r["asset"]
            require(
                0 <= i < len(symbols["assets"]) and i not in roster,
                "duplicate or unknown asset",
            )
            a = symbols["assets"][i]
            b = r["streams"]["bn"]
            require(
                r["summary"] == a["asset"]
                and r["peers"] == a.get("peers", [])
                and not any(
                    [
                        r["output_lost"],
                        b["gaps"],
                        b["invalid"],
                        b["resets"],
                        b["late_resets"],
                    ]
                ),
                "invalid Binance capture",
            )
            roster[i] = a
            expected[i] = r["decisions"]
    require(
        roster and len({a["asset"] for a in roster.values()}) == len(roster),
        "ambiguous market manifest",
    )
    data = {i: array("d") for i in roster}
    last = {}
    seen = Counter()
    first = 0
    prev = 0
    missing = [float("nan")] * 14
    for r in read_lines(root / "market.jsonl"):
        i = r["asset"]
        p = r["price"]
        b = p["bn"]
        d = p["decision_us"]
        t = b["source_us"]
        if not first:
            first = d
            midnight = first // DAY * DAY
            require(0 < symbols["generated_ms"] <= d // 1000, "future symbol snapshot")
        require(
            prev <= d < midnight + DAY
            and last.get(i, 0)
            < t
            <= r["recv_us"]
            <= r["publish_us"]
            <= r["visible_us"]
            <= d
            and i in roster
            and 0 < b["bid"] < b["ask"]
            and min(b["bid_size"], b["ask_size"]) > 0,
            "invalid market clock or book",
        )
        seen[i] += 1
        prev = d
        last[i] = t
        if not begin <= d - midnight < end:
            continue
        f = p["inputs"]
        values = missing
        if f and p["status"] in ("ok", "missing_prior") and d - t <= 500_000:
            values = [
                *f["micro_trend"],
                f["bn_basket_imbalance"],
                f["bn_basket_momentum"],
            ]
            require(
                len(values) == 14
                and all(
                    abs(v) <= limit
                    for v, limit in zip(values, [12] * 12 + [1.000001, 50], strict=True)
                ),
                "invalid inputs",
            )
        data[i].extend((d, t, (b["bid"] + b["ask"]) * 0.5, *values))
    require(
        first and all(seen[i] == n for i, n in expected.items()), "incomplete capture"
    )
    day = datetime.fromtimestamp(midnight // 1_000_000, UTC).date().isoformat()
    full = first <= midnight + begin and prev >= midnight + end
    return (
        day,
        full,
        {
            a["asset"]: (a, moments(data[i], midnight + end) if full else None)
            for i, a in roster.items()
        },
    )


def select(blocks, day, a):
    require(
        all(d < day for d in blocks), "history includes the target day or future data"
    )
    eligible = []
    for d in sorted(blocks):
        if a["asset"] not in blocks[d]:
            continue
        old, m = blocks[d][a["asset"]]
        if m and old["bn"] == a["bn"] and old.get("peers", []) == a.get("peers", []):
            eligible.append((d, m))
    return eligible[-5:]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument(
        "--session", nargs=2, type=hour, metavar=("START_UTC", "END_UTC"), required=True
    )
    parser.add_argument("--symbols", type=Path, required=True)
    parser.add_argument("--history", nargs="+", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    begin, end = args.session
    require(begin < end, "invalid intraday UTC session")
    origin = int(datetime.combine(args.day, time.min, UTC).timestamp()) * 1_000_000
    day = args.day.isoformat()
    blocks = {}
    complete = {}
    for path in args.history:
        d, full, rows = capture(path, begin, end)
        require(d < day and d not in blocks, "duplicate or ineligible history date")
        blocks[d] = rows
        complete[d] = full
    now = time_ns() // 1000
    start = origin + begin
    stop = origin + end
    table = json.loads(args.symbols.read_bytes())
    require(0 < table["generated_ms"] <= now // 1000, "invalid target table")
    names = set().union(*(q.keys() for q in blocks.values()))
    assets = {a["asset"]: a for a in table["assets"] if a["asset"] in names}
    require(names == assets.keys(), "unknown targets")
    statuses = {}
    files = {}
    for name, a in assets.items():
        batches = select(blocks, day, a)
        history = [d for d, _ in batches]
        status = {"history": history, "status": "missing_history"}
        statuses[name] = status
        if len(history) < 5:
            continue
        g, b, n = map(sum, zip(*(m for _, m in batches), strict=True))
        require(np.isfinite(g).all() and np.isfinite(b).all(), "invalid moments")
        if not np.trace(g) > 0:
            status["status"] = "empty_design"
            continue
        status.update(status="shadow", train_n=n)
        files[name] = {
            **status,
            "symbol": name,
            "instrument": a["bn"],
            "day": day,
            "peers": dict(a.get("peers", [])),
            "version": "direct14-decision-v1",
            "clock": "decision_to_source",
            "historical_fixture": False,
            "columns": COLS,
            "primary_ms": 100,
            "horizons_ms": HEADS,
            "half_life_ms": 1800000,
            "start_ms": start // 1000,
            "stop_ms": stop // 1000,
            "gram": g.tolist(),
            "cross": b.tolist(),
        }
    require(not files or time_ns() // 1000 < stop, "target session already ended")
    args.output.mkdir(exist_ok=False)

    def write(name, obj):
        with (args.output / name).open("x") as f:
            json.dump(obj, f, allow_nan=False, indent=2)
            f.write("\n")

    if files:
        write("symbols.json", table)
        targets = []
        for i, (name, model) in enumerate(files.items()):
            model["available_ms"] = max(start // 1000, (time_ns() + 999999) // 1000000)
            require(
                model["available_ms"] < model["stop_ms"],
                "session closed during training",
            )
            key = f"center-{i}.json"
            write(key, model)
            targets.append({"asset": name, "center": key})
        write(
            "pricing.json", {"symbols": "symbols.json", "day": day, "targets": targets}
        )
    write(
        "eligibility.json",
        {
            "day": day,
            "session_us": args.session,
            "full_capture": complete,
            "status": statuses,
        },
    )
    print(
        len(files),
        "of",
        len(names),
        "eligible,",
        len(complete),
        "observed days,",
        sum(complete.values()),
        "full sessions",
    )


if __name__ == "__main__":
    main()
