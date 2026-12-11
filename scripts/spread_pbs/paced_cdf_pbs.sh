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

# A supervisor registration can point to a replacement that already exited
# while the previous publisher still owns the single-writer IPC channel.
is_local_writer() {
  local pid="$1" binary="$2" arg
  local -a args
  [[ -O "/proc/$pid" && "$(readlink "/proc/$pid/cwd")" == "$base_dir" ]] || return 1
  [[ "$(cat "/proc/$pid/comm" 2>/dev/null)" == "$binary" ]] || return 1
  mapfile -d '' -t args < "/proc/$pid/cmdline" || return 1
  [[ "${args[0]:-}" == "$base_dir/$binary" ]] || return 1
  if [[ "$binary" == paced_cdf_pbs ]]; then
    [[ "${#args[@]}" == 3 && "${args[1]}" == --venue && "${args[2]}" == "$venue" ]]
    return
  fi
  local has_venue=false kline_only=false
  for arg in "${!args[@]}"; do
    if [[ "${args[arg]}" == --venue && "${args[arg+1]:-}" == "$venue" ]]; then has_venue=true; fi
    if [[ "${args[arg]}" == --kline-only ]]; then kline_only=true; fi
  done
  [[ "$has_venue" == true && "$kline_only" == true ]]
}

stop_writer() {
  local binary="$1" registration="$2"
  local status=0 pid attempt found=false
  "$supervisor" delete "$registration" || status=$?
  while read -r pid; do
    is_local_writer "$pid" "$binary" || continue
    found=true
    kill -INT "$pid" || { is_local_writer "$pid" "$binary" && return 1; }
    for attempt in {1..100}; do
      is_local_writer "$pid" "$binary" || break
      sleep 0.1
    done
    if is_local_writer "$pid" "$binary"; then
      echo "[ERROR] $venue $binary writer $pid still running" >&2
      return 1
    fi
  done < <(pgrep -u "$(id -u)" -x "$binary" || true)
  [[ "$status" == 0 || "$found" == true ]]
}
case "${1:-}" in
  start-klines)
    [[ -x "$base_dir/spread_pbs" ]] || { echo "[ERROR] missing spread_pbs binary" >&2; exit 1; }
    exec "$supervisor" start "$base_dir/scripts/paced_cdf_pbs.sh" --name "${name}_klines" --cwd "$base_dir" -- run-klines
    ;;
  stop-klines) stop_writer spread_pbs "${name}_klines" ;;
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
  stop) stop_writer paced_cdf_pbs "$name" ;;
  *) echo "Usage: $0 start|stop|start-klines|stop-klines" >&2; exit 2 ;;
esac
