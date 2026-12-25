#!/usr/bin/env bash
# stop.sh [cross_account_monitor|cross_trade_engine]   (default: engine first, then monitor)
# Stopping the engine does not cancel resting orders.
set -euo pipefail
names=("$@"); [[ $# -gt 0 ]] || names=(cross_trade_engine cross_account_monitor)
for name in "${names[@]}"; do
  [[ $name == cross_account_monitor || $name == cross_trade_engine ]] || { echo "unknown process: $name" >&2; exit 2; }
  short=${name:0:15} # pgrep -x compares at most 15 characters
  pmdaemon delete "$name" || true
  for _ in {1..20}; do pgrep -x "$short" >/dev/null || break; pkill -TERM -x "$short" || true; sleep 0.5; done
  if pgrep -x "$short" >/dev/null; then echo "$name did not stop" >&2; exit 1; fi
  echo "$name stopped"
done
