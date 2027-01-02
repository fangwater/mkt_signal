#!/usr/bin/env bash
# JP cron: when a new UTC month starts, keep the last order-size thresholds in use.
# Live workers accept only the current month; the real values arrive later from the
# development host (order_size_rollover.sh --auto). Does nothing once the month is set.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
run=../run/order_size_carry
mkdir -p "$run"
failed=0
for venue in binance-futures okex-futures; do
  out=$(python3 publish_binance_order_size_thresholds.py --mode carry --venue "$venue" --execute \
    --backup "$run/${venue}_$(date -u +%Y%m%dT%H%M%SZ).json" 2>&1) ||
    { echo "$(date -u +%FT%TZ) $venue: carry failed: $out" >&2; failed=1; continue; }
  grep -q '"unchanged": true' <<<"$out" || echo "$(date -u +%FT%TZ) $venue: carried into $(date -u +%Y-%m)"
done
exit "$failed"
