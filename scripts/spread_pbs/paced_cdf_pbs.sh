#!/usr/bin/env bash
# One shared CDF publisher per native futures venue.
set -euo pipefail
base_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ "${1:-}" == "--help" ]]; then
  echo "Usage: ./scripts/paced_cdf_pbs.sh start|stop|start-klines|stop-klines   (from a deployed futures venue)"
  exit 0
fi
venue="$(basename "$base_dir")"
case "$venue" in
  binance-futures|binance-coin-futures|okex-futures|bybit-futures|bitget-futures) ;;
  *) echo "[ERROR] expected a native futures venue directory" >&2; exit 1 ;;
esac
if [[ -f "$base_dir/env.sh" ]]; then
  set -a
  source "$base_dir/env.sh"
  set +a
fi
supervisor="${PMDAEMON_BIN:-pmdaemon}"
name="paced_cdf_${venue//-/_}"
case "${1:-}" in
  start-klines)
    [[ -x "$base_dir/spread_pbs" ]] || { echo "[ERROR] missing spread_pbs binary" >&2; exit 1; }
    exec "$supervisor" start "$base_dir/scripts/paced_cdf_pbs.sh" --name "${name}_klines" --cwd "$base_dir" -- run-klines
    ;;
  stop-klines) exec "$supervisor" delete "${name}_klines" ;;
  run-klines)
    if [[ -f "$base_dir/market.env.sh" ]]; then
      set -a
      source "$base_dir/market.env.sh"
      set +a
    fi
    exec "$base_dir/spread_pbs" --venue "$venue" --kline-only --core "${PACED_KLINE_CORE:?set PACED_KLINE_CORE}"
    ;;
  start)
    [[ -x "$base_dir/paced_cdf_pbs" ]] || { echo "[ERROR] missing paced_cdf_pbs binary" >&2; exit 1; }
    exec "$supervisor" start "$base_dir/paced_cdf_pbs" --name "$name" --cwd "$base_dir" -- --venue "$venue"
    ;;
  stop) exec "$supervisor" delete "$name" ;;
  *) echo "Usage: $0 start|stop|start-klines|stop-klines" >&2; exit 2 ;;
esac
