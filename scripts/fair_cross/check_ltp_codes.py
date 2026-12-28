"""拉取 LTP 官方错误表，按业务码和 HTTP 状态分组核验。仅离线执行。"""
import argparse
import hashlib
from pathlib import Path
import re
from urllib.request import Request, urlopen

URL = "https://apidocliquidity.readme.io/docs/error-codes.md"
TABLE = Path(__file__).resolve().parents[2] / "crates/order_common/src/trade_error_code/rapidx.rs"


def catalog(text):
    header, body = text.split("\n## Error Codes\n", 1)

    def parse(source):
        rows = re.findall(r"^\|\s*`(\d+)`\s*\|\s*([^|]+)\|", source, re.M)
        codes = {int(k): v.strip().replace("`", "") for k, v in rows}
        if not codes or len(codes) != len(rows):
            raise ValueError("missing or duplicate LTP error rows")
        return codes

    return parse(header), parse(body)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--file", type=Path, help="从本地留档复核")
    ap.add_argument("--save", type=Path, help="保存官方 Markdown 供人工复核")
    args = ap.parse_args()
    if args.file:
        raw = args.file.read_bytes()
    else:
        with urlopen(Request(URL, headers={"User-Agent": "curl/8"}), timeout=25) as resp:
            raw = resp.read()
    http, codes = catalog(raw.decode())
    if args.save:
        args.save.write_bytes(raw)
    table = TABLE.read_text()
    known = {int(v) for v in re.findall(r"\(\s*(\d+),", table.split("];")[0])}
    status = {int(v) for v in re.findall(r"^\s*(\d+) => Some", table, re.M)}
    print("LTP", len(codes), "business", len(http), "HTTP", hashlib.sha256(raw).hexdigest())
    for source, local in ((codes, known), (http, status)):
        for code in sorted(source.keys() - local):
            print("missing", code, source[code])
        for code in sorted(local - source.keys()):
            print("retired", code)
    if known != codes.keys() or status != http.keys():
        raise SystemExit("Review the official changes before updating order handling")


if __name__ == "__main__":
    main()
