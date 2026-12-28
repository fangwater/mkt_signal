#!/usr/bin/env bash
# Starts mkt_us_sip under pmdaemon. The tickers come from the Redis set, see symbols.py.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
base=$PWD
source ./env.sh
[[ -r $MKT_US_SIP_KEY_FILE ]] || { echo "missing key file $MKT_US_SIP_KEY_FILE" >&2; exit 1; }
[[ -s config/us_symbols.json ]] || { echo "missing config/us_symbols.json" >&2; exit 1; }
if pgrep -x mkt_us_sip >/dev/null; then echo "mkt_us_sip is already running" >&2; exit 1; fi
pmdaemon delete mkt_us_sip >/dev/null 2>&1 || true
pmdaemon start --name mkt_us_sip --cwd "$base" /usr/bin/bash -- "$base/scripts/run.sh"
