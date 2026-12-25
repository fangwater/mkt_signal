#!/usr/bin/env bash
# stop.sh [tf_mkt_bn|tf_mkt_cross]   (default: both)
set -euo pipefail
names=("$@"); [[ $# -gt 0 ]] || names=(tf_mkt_bn tf_mkt_cross)
for name in "${names[@]}"; do
  [[ $name == tf_mkt_bn || $name == tf_mkt_cross ]] || { echo "unknown process: $name" >&2; exit 2; }
  pmdaemon delete "$name" || true
  for _ in {1..12}; do pgrep -x "$name" >/dev/null || break; pkill -TERM -x "$name" || true; sleep 0.5; done
  if pgrep -x "$name" >/dev/null; then echo "$name did not stop" >&2; exit 1; fi
  echo "$name stopped"
done
