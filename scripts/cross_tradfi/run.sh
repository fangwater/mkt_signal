#!/usr/bin/env bash
# Started by pmdaemon. Reads the keys here so that they never reach pmdaemon's saved config.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source ./env.sh
case "$1" in
  cross_account_monitor) core=$CROSS_MONITOR_CORE ;;
  cross_trade_engine) core=$CROSS_ENGINE_CORE ;;
  *) echo "unknown process: $1" >&2; exit 2 ;;
esac
read_only=${TRADE_ENGINE_READ_ONLY:-1}
source "$CROSS_ACCOUNT_ENV"
export TRADE_ENGINE_READ_ONLY=$read_only # not for the key file to decide
unset OPEN_VENUE HEDGE_VENUE EXEC_VENUE EXEC_START_VENUE VENUE
# The binary pins its hot thread to --core; every other thread stays on these CPUs.
exec taskset -c "$CROSS_SIDE_CPUS" "./$1" --exchanges "$CROSS_EXCHANGES" --core "$core"
