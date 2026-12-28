#!/usr/bin/env bash
set -euo pipefail
pmdaemon delete mkt_us_sip || true
for _ in {1..12}; do pgrep -x mkt_us_sip >/dev/null || break; pkill -TERM -x mkt_us_sip || true; sleep 0.5; done
if pgrep -x mkt_us_sip >/dev/null; then echo "mkt_us_sip did not stop" >&2; exit 1; fi
echo "mkt_us_sip stopped"
