# Sourced by run.sh, start.sh and stop.sh, after env.sh and with $base set.
# Several deployments can run on one host: each looks only at its own directory.

managed_name() { echo "$1${CROSS_PROCESS_SUFFIX:-}"; }

# Core of program $1; empty for viz_server, which is not pinned.
core_of() {
  case "$1" in
    cross_account_monitor) echo "$CROSS_MONITOR_CORE" ;;
    cross_trade_engine) echo "$CROSS_ENGINE_CORE" ;;
    trade_signal) echo "$TRADE_SIGNAL_CORE" ;;
    pre_trade) echo "$PRE_TRADE_CORE" ;;
    persist_manager) echo "$PERSIST_MANAGER_CORE" ;;
    viz_server) ;;
    *) echo "unknown process: $1" >&2; return 2 ;;
  esac
}

# PIDs of this deployment's program $1.
running() {
  local pid
  # pgrep -x compares at most 15 characters.
  for pid in $(pgrep -x "${1:0:15}" || true); do
    if [[ $(readlink "/proc/$pid/cwd" 2>/dev/null) == "$(readlink -f "$base")" ]]; then echo "$pid"; fi
  done
}
