#!/usr/bin/env bash
# stop.sh [process ...]   Same names as start.sh. Default: the engine, then the account monitor.
# Stopping the engine does not cancel resting orders.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
base=$PWD
source ./env.sh
source ./scripts/lib.sh
names=("$@"); [[ $# -gt 0 ]] || names=(cross_trade_engine cross_account_monitor)
for name in "${names[@]}"; do
  core_of "$name" >/dev/null
  pmdaemon delete "$(managed_name "$name")" || true
  for _ in {1..20}; do
    pids=$(running "$name")
    [[ -n $pids ]] || break
    kill -TERM $pids 2>/dev/null || true
    sleep 0.5
  done
  if [[ -n $(running "$name") ]]; then echo "$name did not stop" >&2; exit 1; fi
  echo "$name stopped"
done
