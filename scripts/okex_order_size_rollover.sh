#!/usr/bin/env bash
# Monthly OKX order-size thresholds: sample month -> the following month.
#   okex_order_size_rollover.sh 2026-12             check data, compute, preview on JP (writes nothing)
#   okex_order_size_rollover.sh 2026-12 --execute   publish the CSV that was previewed
# Publishing works only in the month after the sample month (UTC).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
month=${1:?usage: $0 YYYY-MM [--execute]}
[[ $month =~ ^20[0-9]{2}-(0[1-9]|1[0-2])$ ]] || { echo "bad month: $month" >&2; exit 2; }
[[ -z ${2:-} || $2 == --execute ]] || { echo "unknown option: $2" >&2; exit 2; }
root=${TARDIS_ROOT:-/mnt/30.133_xintang/Data/Crypto/TardisSource}
host=${THRESHOLD_HOST:-jp-meta-elvpn}
out=artifacts/okex_order_size_${month/-/}
remote=tlen_config_shared/run/okex_order_size_${month/-/}

publish() { # publish <report name> [extra arguments]
  local report=$1; shift
  ssh "$host" "cd ~/tlen_config_shared && PYTHONPATH=scripts python3 ~/$remote/publish_binance_order_size_thresholds.py \
    --csv ~/$remote/thresholds.csv --mode rollover --report ~/$remote/$report $*"
}

if [[ ${2:-} == --execute ]]; then
  local_sum=$(sha256sum < "$out/calc/thresholds.csv")
  [[ $local_sum == "$(ssh "$host" "sha256sum < ~/$remote/thresholds.csv")" ]] || { echo "run the preview first" >&2; exit 1; }
  publish applied.json --execute --backup "~/$remote/before.json"
  exit
fi

# A rollover must cover exactly the published symbols.
symbols=$(ssh "$host" redis-cli --raw hkeys okex-futures:amount-thresholds | sed 's/-USDT-SWAP$/USDT/' | sort)
[[ -n $symbols ]] || { echo "no published symbols on $host" >&2; exit 1; }
days=$(date -u -d "$month-01 +1 month -1 day" +%d)
missing=0
for symbol in $symbols; do
  for day in $(seq -w 1 "$days"); do
    file=$root/okex_usd_${symbol,,}/trades/okex-swap_trades_$month-${day}_$symbol.csv.gz
    [[ -s $file ]] || { echo "missing $month-$day $symbol"; missing=$((missing + 1)); }
  done
done
((missing == 0)) || { echo "$missing files missing: not computed" >&2; exit 1; }

mkdir -p "$out"
curl -fsS "https://www.okx.com/api/v5/public/instruments?instType=SWAP" -o "$out/okex_instruments.json"
target/release/tardis_order_size --root "$root" --month "$month" --symbols "$(paste -sd, <<<"$symbols")" \
  --exchanges okex-swap --okex-instruments "$out/okex_instruments.json" --workers 24 --output "$out/calc"
ssh "$host" "mkdir -p ~/$remote"
scp -q "$out/calc/thresholds.csv" scripts/publish_binance_order_size_thresholds.py "$host:$remote/"
publish preview.json
