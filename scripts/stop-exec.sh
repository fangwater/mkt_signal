#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/ssh_remote_bash.sh
source "$SCRIPT_DIR/lib/ssh_remote_bash.sh"

SSH_HOST="${EXEC_STOP_HOST:-cta_exec}"
ENV_NAME="${EXEC_STOP_ENV:-}"
VENUE="${EXEC_STOP_VENUE:-}"
CHECK_ONLY=0
CANCEL_ORDERS=0
ARCHIVE_LOGS=0

usage() {
  cat <<'USAGE'
Usage: scripts/stop-exec.sh --env-name <nameNN> [options]

Options:
  --host <ssh-host>     SSH config host (default: cta_exec)
  --env-name <nameNN>   Exec environment (required), e.g. binance_exec_trade01
  --venue <name>        Venue (binance-futures, binance-coin-futures, okex-futures, bybit-futures or bitget-futures)
  --check-only          Validate the target and show matching processes only
  --cancel-orders       After trade_engine stops (exec-pre-trade still running so it
                        persists every cancel/fill), cancel every open order of the Exec
                        venue and verify the book is empty before stopping the rest
                        (native Binance UM/CM, OKX, Bybit, Bitget; RapidX portfolios via
                        rapidx_open_orders)
  --archive-logs        Before stopping, move this env's pmdaemon logs to
                        <env>/run/logs_<UTC>/ so stop/start wrappers cannot truncate them
  -h, --help            Show this help

Live stop order:
  1. trade_engine
  2. (--cancel-orders) cancel all venue open orders, verify empty, settle 5 s
  3. exec-pre-trade
  4. trade_signal (if present)
  5. account_monitor
  6. persist_manager
  7. viz_server
  8. config_server
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --host)
      SSH_HOST="${2:-}"
      shift 2
      ;;
    --env-name)
      ENV_NAME="${2:-}"
      shift 2
      ;;
    --venue)
      VENUE="${2:-}"
      shift 2
      ;;
    --check-only)
      CHECK_ONLY=1
      shift
      ;;
    --cancel-orders)
      CANCEL_ORDERS=1
      shift
      ;;
    --archive-logs)
      ARCHIVE_LOGS=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "[ERROR] unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ ! "$ENV_NAME" =~ ^(binance|okex|bybit|bitget)_exec_[a-z0-9][a-z0-9_-]*([0-9]{2})$ ]]; then
  echo "[ERROR] env-name must match binance_exec_<suffixNN> or okex_exec_<suffixNN>: $ENV_NAME" >&2
  exit 2
fi
INFERRED_EXCHANGE="${BASH_REMATCH[1]}"
INFERRED_VENUE="${INFERRED_EXCHANGE}-futures"
VENUE="${VENUE:-$INFERRED_VENUE}"
case "$VENUE" in
  binance-futures|binance-coin-futures) VENUE_EXCHANGE="binance" ;;
  okex-futures) VENUE_EXCHANGE="okex" ;;
  bybit-futures) VENUE_EXCHANGE="bybit" ;;
  bitget-futures) VENUE_EXCHANGE="bitget" ;;
  *) echo "[ERROR] unsupported venue: $VENUE" >&2; exit 2 ;;
esac
if [[ "$VENUE_EXCHANGE" != "$INFERRED_EXCHANGE" ]]; then
  echo "[ERROR] venue/env-name mismatch: venue=$VENUE env-name=$ENV_NAME" >&2
  exit 2
fi
EXCHANGE="$INFERRED_EXCHANGE"
if [[ -z "$SSH_HOST" || "$SSH_HOST" == -* ]]; then
  echo "[ERROR] invalid SSH host: $SSH_HOST" >&2
  exit 2
fi
if ! command -v ssh >/dev/null 2>&1; then
  echo "[ERROR] required command not found: ssh" >&2
  exit 1
fi

SSH=(ssh -o BatchMode=yes -o ConnectTimeout=15)
REMOTE_HOME="$("${SSH[@]}" "$SSH_HOST" 'printf "%s\n" "$HOME"')"
if [[ "$REMOTE_HOME" != /* || "$REMOTE_HOME" == *$'\n'* ]]; then
  echo "[ERROR] invalid remote home returned by $SSH_HOST: $REMOTE_HOME" >&2
  exit 1
fi
REMOTE_DIR="${REMOTE_HOME}/${ENV_NAME}"
REMOTE_REAL="$("${SSH[@]}" "$SSH_HOST" "readlink -f -- '$REMOTE_DIR'")"
if [[ "$REMOTE_REAL" != "$REMOTE_DIR" ]]; then
  echo "[ERROR] remote target mismatch: expected=$REMOTE_DIR resolved=$REMOTE_REAL" >&2
  exit 1
fi

echo "[INFO] stop target host=$SSH_HOST exchange=$EXCHANGE venue=$VENUE env=$ENV_NAME dir=$REMOTE_DIR"
{
  cat "$SCRIPT_DIR/execution_backend_lib.sh"
  cat <<'REMOTE_STOP'
set -euo pipefail

target="$1"
exchange="$2"
venue="$3"
check_only="$4"
cancel_orders="$5"
archive_logs="$6"
if [[ -d "$HOME/.local/bin" ]]; then
  export PATH="$HOME/.local/bin:$PATH"
fi
scripts_dir="$target/scripts"

if [[ ! -d "$target" || "$(readlink -f -- "$target")" != "$target" ]]; then
  echo "[ERROR] invalid remote target: $target" >&2
  exit 1
fi
if [[ "$(basename "$target")" != "${exchange}_exec_"* ]]; then
  echo "[ERROR] exchange/target mismatch: exchange=$exchange target=$target" >&2
  exit 1
fi
if [[ "$venue" != "${exchange}-futures" && "$venue" != "binance-coin-futures" ]]; then
  echo "[ERROR] venue/exchange mismatch: venue=$venue exchange=$exchange" >&2
  exit 1
fi

required_files=(
  "$target/env.sh"
  "$scripts_dir/process_match_lib.sh"
  "$scripts_dir/stop_exec_trade_engine.sh"
  "$scripts_dir/stop_exec_pre_trade.sh"
  "$scripts_dir/stop_account_monitor.sh"
  "$scripts_dir/stop_exec_persist_manager.sh"
  "$scripts_dir/stop_exec_viz_server.sh"
  "$scripts_dir/stop_exec_config_server.sh"
)
for required_file in "${required_files[@]}"; do
  if [[ ! -f "$required_file" ]]; then
    echo "[ERROR] required remote file not found: $required_file" >&2
    exit 1
  fi
done
for required_command in bash pmdaemon ps readlink awk grep; do
  if ! command -v "$required_command" >/dev/null 2>&1; then
    echo "[ERROR] required remote command not found: $required_command" >&2
    exit 1
  fi
done

if ! (
  set +u
  set -a
  # shellcheck disable=SC1090
  source "$target/env.sh" >/dev/null 2>&1
  set +a
  [[ "${EXEC_VENUE:-${VENUE:-}}" == "$venue" ]]
); then
  echo "[ERROR] env.sh must provide matching EXEC_VENUE=$venue" >&2
  exit 1
fi

target_executables=(
  "$target/exec-pre-trade"
  "$target/trade_signal"
  "$target/account_monitor"
  "$target/binance_account_monitor"
  "$target/okex_account_monitor"
  "$target/rapidx_account_monitor"
  "$target/viz_server"
  "$target/trade_engine"
  "$target/persist_manager"
)
config_server="$scripts_dir/exec_config_server.py"

find_running_targets() {
  local pid=""
  local exe=""
  local args=""
  local target_exe=""

  while read -r pid comm; do
    [[ -n "$pid" ]] || continue
    case "$comm" in
      exec-pre-trade|trade_signal|account_monitor|*_account*|viz_server|trade_engine|persist_manager) ;;
      *) continue ;;
    esac
    exe="$(readlink "/proc/$pid/exe" 2>/dev/null || true)"
    exe="${exe% (deleted)}"
    for target_exe in "${target_executables[@]}"; do
      if [[ "$exe" == "$target_exe" ]]; then
        args="$(ps -p "$pid" -o args= 2>/dev/null || true)"
        echo "pid=$pid exe=$exe args=$args"
        break
      fi
    done
  done < <(ps -eo pid=,comm=)

  while read -r pid args; do
    [[ -n "$pid" ]] || continue
    if [[ "$args" == *"$config_server"* ]]; then
      echo "pid=$pid config_server=$args"
    fi
  done < <(ps -eo pid=,args=)
  return 0
}

# Values below are non-secret selectors only; credentials stay inside the cancel subshell.
env_value() {
  (
    set +u
    set -a
    # shellcheck disable=SC1090
    source "$target/env.sh" >/dev/null 2>&1
    set +a
    printf '%s\n' "${!1:-}"
  )
}

cancel_script=""
cancel_execute_args=()
cancel_verify_args=()
cancel_empty_regex=""
if [[ "$cancel_orders" == "1" ]]; then
  backend="$(
    set +u
    set -a
    # shellcheck disable=SC1090
    source "$target/env.sh" >/dev/null 2>&1
    set +a
    execution_backend_for_exchange "$exchange"
  )" || {
    echo "[ERROR] cannot resolve execution backend from env.sh" >&2
    exit 1
  }
  account_mode="$(env_value BINANCE_ACCOUNT_MODE)"
  account_mode="${account_mode^^}"
  case "$backend:$venue:$account_mode" in
    native:binance-futures:STANDARD)
      cancel_script="$scripts_dir/binance_cancel_all_std_um_ws_orders.py"
      cancel_verify_args=(--env-dir "$target")
      cancel_execute_args=(--env-dir "$target" --execute)
      cancel_empty_regex='^\[plan\] no open UM futures orders found'
      ;;
    native:binance-futures:UNIFIED)
      cancel_script="$scripts_dir/binance_cancel_all_unified_open_orders.py"
      cancel_verify_args=(--scope um)
      cancel_execute_args=(--scope um --execute)
      cancel_empty_regex='^\[um\] no open-order symbols found'
      ;;
    native:binance-coin-futures:STANDARD)
      cancel_script="$scripts_dir/binance_cancel_all_std_cm_orders.py"
      cancel_verify_args=(--env-dir "$target")
      cancel_execute_args=(--env-dir "$target" --execute)
      cancel_empty_regex='^COIN-M open_orders=0 '
      ;;
    native:binance-coin-futures:UNIFIED)
      cancel_script="$scripts_dir/binance_cancel_all_unified_open_orders.py"
      cancel_verify_args=(--scope cm)
      cancel_execute_args=(--scope cm --execute)
      cancel_empty_regex='^\[cm\] no open-order symbols found'
      ;;
    native:okex-futures:*)
      cancel_script="$scripts_dir/okx_swap_open_orders.py"
      cancel_verify_args=(--inst-type SWAP --fetch-all --max-pages 0)
      cancel_execute_args=(--inst-type SWAP --fetch-all --max-pages 0 --cancel)
      cancel_empty_regex='^Open orders count: 0$'
      ;;
    native:bybit-futures:*)
      cancel_script="$scripts_dir/bybit_cancel_all_um_orders.py"
      cancel_verify_args=(--env-dir "$target")
      cancel_execute_args=(--env-dir "$target" --execute)
      cancel_empty_regex='^\[bybit\] open linear orders: 0$'
      ;;
    native:bitget-futures:*)
      cancel_script="$scripts_dir/bitget_cancel_all_um_orders.py"
      cancel_verify_args=()
      cancel_execute_args=(--execute)
      cancel_empty_regex='^\[bitget\] open usdt-futures orders: 0$'
      ;;
    ltp:binance-futures:*|ltp:okex-futures:*)
      # Portfolio-scoped RapidX orders (spot, margin, perp); --execute cancels and verifies.
      cancel_script="$target/rapidx_open_orders"
      cancel_verify_args=(--exchange "$exchange")
      cancel_execute_args=(--exchange "$exchange" --execute)
      cancel_empty_regex='^\[plan\] no RapidX spot, margin, or perpetual open orders found'
      ;;
    *)
      echo "[ERROR] --cancel-orders has no verified cancel command for backend=$backend venue=$venue account_mode=${account_mode:-unset}" >&2
      exit 1
      ;;
  esac
  if [[ ! -f "$cancel_script" ]]; then
    echo "[ERROR] cancel script not found: $cancel_script (publish it first)" >&2
    exit 1
  fi
  if ! command -v python3 >/dev/null 2>&1; then
    echo "[ERROR] required remote command not found: python3" >&2
    exit 1
  fi
  echo "[INFO] cancel plan: script=$(basename "$cancel_script") venue=$venue account_mode=${account_mode:-n/a}"
fi

run_cancel_script() {
  (
    set +u
    set -a
    # shellcheck disable=SC1090
    source "$target/env.sh" >/dev/null 2>&1
    set +a
    cd "$target"
    if [[ "$cancel_script" == *.py ]]; then
      python3 "$cancel_script" "$@" </dev/null 2>&1
    else
      "$cancel_script" "$@" </dev/null 2>&1
    fi
  )
}

cancel_and_verify_orders() {
  local output="" status=0 attempt=0 empty=0
  echo
  echo "[STEP] cancel all $venue open orders"
  set +e
  output="$(run_cancel_script "${cancel_execute_args[@]}")"
  status=$?
  set -e
  [[ -n "$output" ]] && printf '%s\n' "$output"
  if [[ "$status" -ne 0 ]]; then
    echo "[ERROR] cancel script failed with status=$status; remaining processes left running for inspection" >&2
    exit "$status"
  fi
  for attempt in 1 2 3; do
    echo "[INFO] verifying open orders are empty (attempt $attempt/3)"
    set +e
    output="$(run_cancel_script "${cancel_verify_args[@]}")"
    status=$?
    set -e
    [[ -n "$output" ]] && printf '%s\n' "$output"
    if [[ "$status" -ne 0 ]] || grep -Eq '^(\[WARN\]|\[ERROR\]|WARN:|ERROR:)' <<<"$output"; then
      echo "[ERROR] unable to verify open orders after cancellation" >&2
      exit 1
    fi
    if grep -Eq "$cancel_empty_regex" <<<"$output"; then
      empty=1
      break
    fi
    [[ "$attempt" -lt 3 ]] && sleep 1
  done
  if [[ "$empty" -ne 1 ]]; then
    echo "[ERROR] open orders remain after cancellation; stopping sequence" >&2
    exit 1
  fi
  echo "[INFO] all $venue open orders confirmed empty"
}

archive_env_logs() {
  local log_dir="$HOME/.pmdaemon/logs"
  local env_basename suffix short dest moved=0 file
  env_basename="$(basename "$target")"
  suffix="${env_basename#"${exchange}"_exec_}"
  case "$exchange" in
    binance) short=bn ;;
    okex) short=ok ;;
    bybit) short=bb ;;
    bitget) short=bg ;;
    *) short="$exchange" ;;
  esac
  dest="$target/run/logs_$(date -u +%Y%m%dT%H%M%SZ)"
  [[ -d "$log_dir" ]] || { echo "[INFO] no pmdaemon log dir; nothing to archive"; return 0; }
  shopt -s nullglob
  local -a files=(
    "$log_dir"/exec_*_"${env_basename}"-out.log
    "$log_dir"/exec_*_"${env_basename}"-error.log
    "$log_dir"/exec_am_"${short}"_"${suffix}"-out.log
    "$log_dir"/exec_am_"${short}"_"${suffix}"-error.log
  )
  shopt -u nullglob
  [[ "${#files[@]}" -gt 0 ]] || { echo "[INFO] no pmdaemon logs matched $env_basename"; return 0; }
  mkdir -p "$dest"
  chmod 700 "$dest"
  local -A seen=()
  for file in "${files[@]}"; do
    [[ -n "${seen[$file]:-}" ]] && continue
    seen[$file]=1
    # A log may vanish between glob and move (already archived by an earlier attempt).
    [[ -e "$file" ]] || continue
    # Same filesystem: running processes keep appending to the moved inode until they exit.
    if mv -- "$file" "$dest/" 2>/dev/null; then
      moved=$((moved + 1))
    fi
  done
  echo "[INFO] archived $moved pmdaemon log files to $dest"
}

echo "[INFO] remote preflight passed"
running_before="$(find_running_targets)"
if [[ -n "$running_before" ]]; then
  echo "[INFO] matching processes before stop:"
  printf '%s\n' "$running_before"
else
  echo "[INFO] no matching processes are currently running"
fi
if [[ "$check_only" == "1" ]]; then
  if [[ "$cancel_orders" == "1" ]]; then
    echo "[INFO] dry-run open orders (no cancel):"
    run_cancel_script "${cancel_verify_args[@]}" || true
  fi
  echo "[INFO] check-only complete; no process or order changes were made"
  exit 0
fi

run_step() {
  local description="$1"
  shift
  echo
  echo "[STEP] $description"
  "$@" </dev/null
}

cd "$target"
env_basename="$(basename "$target")"
echo "[WARN] LIVE stop begins: env=$env_basename venue=$venue cancel_orders=$cancel_orders"
if [[ "$archive_logs" == "1" ]]; then
  archive_env_logs
fi
run_step "stop trade_engine" bash "$scripts_dir/stop_exec_trade_engine.sh"
if [[ "$cancel_orders" == "1" ]]; then
  # Without trade_engine no new order can reach the venue (order_reqs keeps no history, so
  # nothing queued is replayed on restart). exec-pre-trade keeps running on purpose: it still
  # receives account_monitor updates and persists every cancel and last fill of its children.
  # Stopping it before the cancel lost those fills from persist/NAV (2026-12-05 XRPUSDT).
  exe="$target/trade_engine"
  for pid in $(pgrep -f -- "$exe" || true); do
    if [[ "$(readlink "/proc/$pid/exe" 2>/dev/null)" == "$exe"* ]]; then
      echo "[ERROR] $exe still running (pid=$pid); refusing to cancel while orders can be placed" >&2
      exit 1
    fi
  done
  cancel_and_verify_orders
  settle="${EXEC_STOP_CANCEL_SETTLE_SECONDS:-5}"
  echo "[INFO] waiting ${settle}s for exec-pre-trade to persist cancel/fill updates"
  sleep "$settle"
fi
run_step "stop exec-pre-trade" bash "$scripts_dir/stop_exec_pre_trade.sh"
# Exec does not use trade_signal; older environments may not even have its stop wrapper.
if [[ -f "$scripts_dir/stop_exec_trade_signal.sh" ]]; then
  run_step "stop trade_signal" bash "$scripts_dir/stop_exec_trade_signal.sh"
elif pgrep -f -- "$target/trade_signal" >/dev/null 2>&1; then
  echo "[ERROR] trade_signal is running but $scripts_dir/stop_exec_trade_signal.sh is missing" >&2
  exit 1
else
  echo "[INFO] trade_signal stop wrapper absent and trade_signal not running; skipped"
fi
run_step "stop account_monitor" bash "$scripts_dir/stop_account_monitor.sh"
run_step "stop persist_manager" bash "$scripts_dir/stop_exec_persist_manager.sh"
run_step "stop viz_server" bash "$scripts_dir/stop_exec_viz_server.sh"
run_step "stop config_server" bash "$scripts_dir/stop_exec_config_server.sh"

remaining="$(find_running_targets)"
if [[ -n "$remaining" ]]; then
  echo "[ERROR] matching processes remain after stop:" >&2
  printf '%s\n' "$remaining" >&2
  exit 1
fi
echo
echo "[INFO] stop complete: env=$env_basename processes_stopped=true orders_cancelled=$cancel_orders"
REMOTE_STOP
} | ssh_remote_bash SSH "$SSH_HOST" "$REMOTE_DIR" "$EXCHANGE" "$VENUE" "$CHECK_ONLY" "$CANCEL_ORDERS" "$ARCHIVE_LOGS"
