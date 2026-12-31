#!/usr/bin/env bash
# start.sh [process ...]   Default: the account monitor and the engine. Also: persist_manager,
# pre_trade, trade_signal, viz_server.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
base=$PWD
source ./env.sh
source ./scripts/lib.sh
[[ -s trade_engine.toml ]] || { echo "trade_engine.toml with two local_ips is required" >&2; exit 1; }
[[ -s $CROSS_ACCOUNT_ENV ]] || { echo "missing key file: $CROSS_ACCOUNT_ENV" >&2; exit 1; }
names=("$@"); [[ $# -gt 0 ]] || names=(cross_account_monitor cross_trade_engine)
for name in "${names[@]}"; do
  core=$(core_of "$name")
  if [[ -n $(running "$name") ]]; then echo "$name is already running" >&2; exit 1; fi
  # persist_manager shares its core with the other deployments.
  [[ -n $core && $name != persist_manager ]] || continue
  busy=$(ps -eLo psr=,uid=,pid=,comm= | awk -v c="$core" -v u="$(id -u)" '$1==c && $2==u')
  if [[ -n $busy ]]; then echo "CPU $core is in use: $busy" >&2; exit 1; fi
done
for name in "${names[@]}"; do
  pmdaemon delete "$(managed_name "$name")" >/dev/null 2>&1 || true
  pmdaemon start --name "$(managed_name "$name")" --cwd "$base" /usr/bin/bash -- "$base/scripts/run.sh" "$name"
done
case "${TRADE_ENGINE_READ_ONLY:-1}" in
  0 | false) echo "engine mode: TRADING ENABLED" ;;
  *) echo "engine mode: read-only" ;;
esac
