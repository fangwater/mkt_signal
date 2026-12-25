#!/usr/bin/env bash
# start.sh [tf_mkt_bn|tf_mkt_cross]   (default: both, from one fresh symbol table)
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
base=$PWD
source ./env.sh
names=("$@"); [[ $# -gt 0 ]] || names=(tf_mkt_bn tf_mkt_cross)
for name in "${names[@]}"; do
  case "$name" in
    tf_mkt_bn) core=$TF_MKT_BN_CORE ;;
    tf_mkt_cross) core=$TF_MKT_CROSS_CORE ;;
    *) echo "unknown process: $name" >&2; exit 2 ;;
  esac
  if pgrep -x "$name" >/dev/null; then echo "$name is already running" >&2; exit 1; fi
  busy=$(ps -eLo psr=,uid=,pid=,comm= | awk -v c="$core" -v u="$(id -u)" '$1==c && $2==u')
  if [[ -n $busy ]]; then echo "CPU $core is in use: $busy" >&2; exit 1; fi
done
# Asset ids are positions in this table, so both processes must share one file.
# Only refresh it when neither process is running.
if ! pgrep -x 'tf_mkt_bn|tf_mkt_cross' >/dev/null; then
  if python3 scripts/gen_symbols.py --peers config/tf_mkt_peers.json --out config/symbols.json.new; then
    mv config/symbols.json.new config/symbols.json
  elif [[ -s config/symbols.json ]]; then
    echo "[WARN] symbol refresh failed, using the previous table" >&2
  else
    echo "symbol table could not be built" >&2; exit 1
  fi
fi
for name in "${names[@]}"; do
  pmdaemon delete "$name" >/dev/null 2>&1 || true
  pmdaemon start --name "$name" --cwd "$base" /usr/bin/bash -- "$base/scripts/run.sh" "$name"
done
