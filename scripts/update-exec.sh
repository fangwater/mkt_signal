#!/usr/bin/env bash
# Full Exec republish: build -> stop + cancel/verify orders -> publish every binary -> start.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SSH_HOST="${EXEC_UPDATE_HOST:-cta_exec}"
ENV_NAME="${EXEC_UPDATE_ENV:-}"
VENUE="${EXEC_UPDATE_VENUE:-}"
SKIP_BUILD=0
CANCEL_ORDERS=1
CHECK_ONLY=0

usage() {
  cat <<'USAGE'
Usage: scripts/update-exec.sh --env-name <nameNN> [options]

Options:
  --host <ssh-host>     SSH config host (default: cta_exec; JP: jp-meta-elvpn)
  --env-name <nameNN>   Exec environment (required), e.g. binance_exec_trade03
  --venue <name>        Venue (inferred from env-name when omitted)
  --skip-build          Reuse release binaries already built by publish-exec.sh --build-only
  --no-cancel           Do not cancel open orders while stopped (only after the operator
                        verified the book manually)
  --check-only          Run every step's check-only mode; no process, file or order changes
  -h, --help            Show this help

Live update order:
  1. Build every Exec release binary locally (exec-pre-trade, trade_engine, account
     monitor, viz_server, persist_manager); a build failure changes nothing. Exec does not
     use trade_signal: it is neither built nor published, and must stay stopped
  2. Archive this env's pmdaemon logs, stop trade_engine and exec-pre-trade, cancel all
     open orders of the venue and verify the book is empty, then stop the rest
  3. Publish all prebuilt files with SHA-256 verification (viz_server included)
  4. Start persist_manager, trade_engine, account_monitor, exec-pre-trade, viz_server,
     config_server with a health check after every step (trade_signal stays stopped)

Set CARGO_TARGET_DIR to build/publish from another target dir (root disk is small).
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
    --skip-build)
      SKIP_BUILD=1
      shift
      ;;
    --no-cancel)
      CANCEL_ORDERS=0
      shift
      ;;
    --check-only)
      CHECK_ONLY=1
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

if [[ -z "$ENV_NAME" ]]; then
  echo "[ERROR] --env-name is required" >&2
  usage >&2
  exit 2
fi
if [[ -z "$SSH_HOST" || "$SSH_HOST" == -* ]]; then
  echo "[ERROR] invalid SSH host: $SSH_HOST" >&2
  exit 2
fi

common=(--host "$SSH_HOST" --env-name "$ENV_NAME")
if [[ -n "$VENUE" ]]; then
  common+=(--venue "$VENUE")
fi
stop_args=(--archive-logs)
if [[ "$CANCEL_ORDERS" -eq 1 ]]; then
  stop_args+=(--cancel-orders)
fi

if [[ "$CHECK_ONLY" -eq 1 ]]; then
  echo "[PHASE] check-only: stop target"
  "$ROOT_DIR/scripts/stop-exec.sh" "${common[@]}" "${stop_args[@]}" --check-only
  echo "[PHASE] check-only: start target"
  "$ROOT_DIR/scripts/start-exec.sh" "${common[@]}" --check-only
  echo "[INFO] check-only complete; nothing was changed"
  exit 0
fi

if [[ "$SKIP_BUILD" -eq 0 ]]; then
  echo "[PHASE] build local release binaries"
  "$ROOT_DIR/scripts/publish-exec.sh" "${common[@]}" --build-only
fi

echo "[PHASE] stop remote Exec stack (cancel_orders=$CANCEL_ORDERS)"
"$ROOT_DIR/scripts/stop-exec.sh" "${common[@]}" "${stop_args[@]}"

echo "[PHASE] publish prebuilt Exec files"
"$ROOT_DIR/scripts/publish-exec.sh" "${common[@]}" --skip-build

echo "[PHASE] start remote Exec stack"
"$ROOT_DIR/scripts/start-exec.sh" "${common[@]}"

echo "[INFO] Exec update complete: host=$SSH_HOST env=$ENV_NAME cancel_orders=$CANCEL_ORDERS"
