#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
[[ -f "${BASE_DIR}/env.sh" ]] && source "${BASE_DIR}/env.sh"
export enable_ipc_fast_poll=0
export ENABLE_IPC_FAST_POLL=0

VENUE="${EXEC_VENUE:-${VENUE:-}}"
case "$VENUE" in
  binance-futures|binance-coin-futures) EXCHANGE="binance" ;;
  okex-futures) EXCHANGE="okex" ;;
  bybit-futures) EXCHANGE="bybit" ;;
  bitget-futures) EXCHANGE="bitget" ;;
  cme-futures|cbot-futures|nymex-futures|comex-futures) EXCHANGE="cqg" ;;
  *) echo "[ERROR] unsupported EXEC_VENUE: $VENUE" >&2; exit 1 ;;
esac
if [[ -n "${EXEC_START_VENUE:-}" && "$VENUE" != "$EXEC_START_VENUE" ]]; then
  echo "[ERROR] EXEC_VENUE and EXEC_START_VENUE must name the same market" >&2
  exit 1
fi
export EXEC_VENUE="$VENUE"

dir_tag="$(basename "$BASE_DIR" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9_-]/_/g')"
export PMDAEMON_NAME="${PMDAEMON_NAME:-exec_te_${dir_tag}}"
exec "${SCRIPT_DIR}/start_trade_engine.sh" "$EXCHANGE"
