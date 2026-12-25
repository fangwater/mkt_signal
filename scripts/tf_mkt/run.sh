#!/usr/bin/env bash
# Started by pmdaemon. Reads the key here so that it never reaches pmdaemon's saved config.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source ./env.sh
case "$1" in
  tf_mkt_bn)
    source "$TF_MKT_SBE_KEY_FILE"
    unset BINANCE_API_KEY BINANCE_API_SECRET
    core=$TF_MKT_BN_CORE ;;
  tf_mkt_cross) core=$TF_MKT_CROSS_CORE ;;
  *) echo "unknown process: $1" >&2; exit 2 ;;
esac
unset IPC_NAMESPACE
# Housekeeping CPUs for the logger thread; the binary pins its market-data thread to --core.
exec taskset -c 0-5 "./$1" --core "$core" --symbols config/symbols.json \
  --primary-ip "$TF_MKT_PRIMARY_IP" --secondary-ip "$TF_MKT_SECONDARY_IP" \
  --poll "${TF_MKT_POLL:-block}"
