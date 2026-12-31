#!/usr/bin/env bash
# Started by pmdaemon. Reads the keys here so that they never reach pmdaemon's saved config.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source ./env.sh
source ./scripts/lib.sh
name=$1
core=$(core_of "$name")
side=$CROSS_SIDE_CPUS
case "$name" in
  cross_account_monitor | cross_trade_engine)
    read_only=${TRADE_ENGINE_READ_ONLY:-1}
    source "$CROSS_ACCOUNT_ENV"
    export TRADE_ENGINE_READ_ONLY=$read_only # not for the key file to decide
    unset OPEN_VENUE HEDGE_VENUE EXEC_VENUE EXEC_START_VENUE VENUE
    args=(--exchanges "$CROSS_EXCHANGES" --core "$core")
    ;;
  pre_trade)
    source "$CROSS_ACCOUNT_ENV"
    args=(--open-venue "$OPEN_VENUE" --hedge-venue "$HEDGE_VENUE" --core "$core")
    ;;
  trade_signal) args=(--core "$core") ;;
  persist_manager) args=(--core "$core") side=$core ;;
  viz_server) args=() ;;
esac
# The binary pins its hot thread to --core; every other thread stays on these CPUs.
exec taskset -c "$side" "./$name" "${args[@]}"
