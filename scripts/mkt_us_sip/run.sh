#!/usr/bin/env bash
# Started by pmdaemon. Reads the key here so that it never reaches pmdaemon's saved config.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source ./env.sh
source "$MKT_US_SIP_KEY_FILE"
unset IPC_NAMESPACE
zmq=()
[[ -z ${MKT_US_SIP_ZMQ_BIND_IP:-} ]] ||
  zmq=(--zmq-bind-ip "$MKT_US_SIP_ZMQ_BIND_IP" --zmq-port "$MKT_US_SIP_ZMQ_PORT")
# No latency requirement: shares the housekeeping CPUs.
redis=()
[[ -z ${MKT_US_SIP_REDIS_KEY:-} ]] || redis=(--redis-key "$MKT_US_SIP_REDIS_KEY")
exec taskset -c 0-5 ./mkt_us_sip --symbols config/us_symbols.json \
  --source-ip "$MKT_US_SIP_SOURCE_IP" "${zmq[@]}" "${redis[@]}"
