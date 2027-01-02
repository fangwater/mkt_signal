#!/usr/bin/env bash
# Monthly order-size thresholds: sample month -> the following month.
#   order_size_rollover.sh MARKET 2026-12             check data, compute, preview on JP (writes nothing)
#   order_size_rollover.sh MARKET 2026-12 --execute   publish the CSV that was previewed
#   order_size_rollover.sh --auto                     cron: at a new month keep the last thresholds in use, then
#                                                     publish the real ones once every sample file is complete
# MARKET is binance-futures or okex-futures.
# Publishing works only in the month after the sample month (UTC).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
self=scripts/order_size_rollover.sh
host=${THRESHOLD_HOST:-jp-meta-elvpn}
ssh_opts=(-o BatchMode=yes -o ConnectTimeout=15)

if [[ ${1:-} == --auto ]]; then
  exec 9>"${XDG_RUNTIME_DIR:-/tmp}/order_size_rollover.$UID.lock"
  flock -n 9 || exit 0
  this=$(date -u +%Y-%m)
  sample=$(date -u -d "$this-01 -1 day" +%Y-%m)
  failed=0
  for market in binance-futures okex-futures; do
    state=$(ssh -n "${ssh_opts[@]}" "$host" redis-cli --raw hmget "$market:amount-thresholds:meta" apply_month carried_from) || { failed=1; continue; }
    applied=$(sed -n 1p <<<"$state"); carried=$(sed -n 2p <<<"$state")
    [[ $applied != "$this" || -n $carried ]] || continue
    if [[ $applied != "$this" ]]; then
      # Live workers accept only the current month, so relabel the last thresholds first.
      dir=tlen_config_shared/run/${market%-futures}_order_size_carry
      if ssh -n "${ssh_opts[@]}" "$host" "mkdir -p ~/$dir" &&
        scp -q "${ssh_opts[@]}" scripts/publish_binance_order_size_thresholds.py "$host:$dir/" &&
        ssh -n "${ssh_opts[@]}" "$host" "cd ~/tlen_config_shared && PYTHONPATH=scripts python3 ~/$dir/publish_binance_order_size_thresholds.py \
          --mode carry --venue $market --execute --backup ~/$dir/before_$(date -u +%Y%m%dT%H%M%SZ).json >/dev/null"; then
        echo "$(date -u +%FT%TZ) $market: carried $applied thresholds into $this"
      else
        echo "$(date -u +%FT%TZ) $market: could not carry $applied into $this" >&2
        failed=1
      fi
    fi
    # An incomplete month exits non-zero and is retried by the next run.
    if "$self" "$market" "$sample" && "$self" "$market" "$sample" --execute; then
      echo "$(date -u +%FT%TZ) $market: published $this"
    else
      echo "$(date -u +%FT%TZ) $market: not published, will retry" >&2
      failed=1
    fi
  done
  exit "$failed"
fi

market=${1:-}; month=${2:-}
case "$market" in
  binance-futures) exchange=binance-futures; prefix=binance_usd_ ;;
  okex-futures) exchange=okex-swap; prefix=okex_usd_ ;;
  *) echo "usage: $0 binance-futures|okex-futures YYYY-MM [--execute] | --auto" >&2; exit 2 ;;
esac
[[ $month =~ ^20[0-9]{2}-(0[1-9]|1[0-2])$ ]] || { echo "bad month: $month" >&2; exit 2; }
[[ -z ${3:-} || $3 == --execute ]] || { echo "unknown option: $3" >&2; exit 2; }
root=${TARDIS_ROOT:-/mnt/nfs/30.133_xt_crypto/TardisSource}
name=${market%-futures}_order_size_${month/-/}
out=${ORDER_SIZE_STATE:-$HOME/.local/state/order-size-rollover}/$name
remote=tlen_config_shared/run/$name

publish() { # publish <report name> [extra arguments]
  local report=$1; shift
  ssh -n "${ssh_opts[@]}" "$host" "cd ~/tlen_config_shared && PYTHONPATH=scripts python3 ~/$remote/publish_binance_order_size_thresholds.py \
    --csv ~/$remote/thresholds.csv --mode rollover --report ~/$remote/$report $*"
}

if [[ ${3:-} == --execute ]]; then
  local_sum=$(sha256sum < "$out/calc/thresholds.csv")
  [[ $local_sum == "$(ssh -n "${ssh_opts[@]}" "$host" "sha256sum < ~/$remote/thresholds.csv")" ]] || { echo "run the preview first" >&2; exit 1; }
  publish applied.json --execute --backup "~/$remote/before_$(date -u +%Y%m%dT%H%M%SZ).json"
  exit
fi

# A rollover must cover exactly the published symbols.
symbols=$(ssh -n "${ssh_opts[@]}" "$host" redis-cli --raw hkeys "$market:amount-thresholds" | sed 's/-USDT-SWAP$/USDT/' | sort)
[[ -n $symbols ]] || { echo "no published symbols on $host" >&2; exit 1; }
days=$(date -u -d "$month-01 +1 month -1 day" +%d)
missing=0
settled=$(date -d '-10 minutes' +%s)
for symbol in $symbols; do
  for day in $(seq -w 1 "$days"); do
    file=$root/$prefix${symbol,,}/trades/${exchange}_trades_$month-${day}_$symbol.csv.gz
    # A file modified within ten minutes may still be copying.
    if [[ ! -s $file ]] || (($(stat -c %Y "$file") > settled)); then
      echo "missing $month-$day $symbol"; missing=$((missing + 1))
    fi
  done
done
((missing == 0)) || { echo "$missing files missing: not computed" >&2; exit 1; }

mkdir -p "$out"
rm -rf "$out/calc" # output of an interrupted or repeated preview
extra=()
if [[ $market == okex-futures ]]; then
  # cron has no proxy here; the JP host reaches OKX directly.
  ssh -n "${ssh_opts[@]}" "$host" "curl -fsS --max-time 30 'https://www.okx.com/api/v5/public/instruments?instType=SWAP'" >"$out/okex_instruments.json"
  extra=(--okex-instruments "$out/okex_instruments.json")
fi
target/release/tardis_order_size --root "$root" --month "$month" --symbols "$(paste -sd, <<<"$symbols")" \
  --exchanges "$exchange" "${extra[@]}" --workers "${WORKERS:-24}" --output "$out/calc"
ssh -n "${ssh_opts[@]}" "$host" "mkdir -p ~/$remote"
scp -q "${ssh_opts[@]}" "$out/calc/thresholds.csv" scripts/publish_binance_order_size_thresholds.py "$host:$remote/"
publish preview.json
