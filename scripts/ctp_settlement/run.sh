#!/usr/bin/env bash
# Deployed only on the external Chuangyuan host.
set -euo pipefail
set +x
umask 077
base=/home/ubuntu/ctp_chuangyuan01
job="$base/data/settlement-releases/current"
set -a
source "$base/env.sh" >/dev/null
source "$base/config/settlement-upload.env"
set +a
exec /usr/bin/python3 "$job/collect.py" --config "$job/collector.toml"
