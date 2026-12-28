#!/usr/bin/env bash
# Foreground writer, started by PM2: Alpaca history API -> topic us-stock-sip.
# Continues after the last stored slice; US_SLICE_START only matters for an empty topic.
# alpaca.env (mode 600) holds APCA_API_KEY_ID and APCA_API_SECRET_KEY.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source ./alpaca.env
export RUST_LOG=${RUST_LOG:-info}
# The line to Alpaca is slow per connection (220 ms, losses), hence many of them.
start=()
[[ -z ${US_SLICE_START:-} ]] || start=(--start "$US_SLICE_START")
exec ./us_stock_slice --symbols config/us_symbols.json --brokers 10.61.10.32:9092 \
  --concurrency 96 "${start[@]}"
