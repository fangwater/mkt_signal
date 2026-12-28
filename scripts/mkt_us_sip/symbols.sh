#!/usr/bin/env bash
# See symbols.py. mkt_us_sip follows within seconds, without a restart.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source ./env.sh
source "$MKT_US_SIP_KEY_FILE"
exec python3 scripts/symbols.py "$@"
