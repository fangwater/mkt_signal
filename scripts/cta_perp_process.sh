#!/usr/bin/env bash
# Start or stop the per-symbol worker of this environment. Dry run without --execute.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
action="${1:-}"; execute="${2:-}"
[[ "$action" == start || "$action" == stop ]] || { echo 'Usage: cta_perp_process.sh start|stop [--execute]' >&2; exit 1; }
[[ -z "$execute" || "$execute" == --execute ]] || { echo "[ERROR] unknown option $execute" >&2; exit 1; }
# Use an independent supervisor slot even for stop and dry-run.
name="${BASE_DIR##*/}"
case "$name" in
  cta-perp-s41|cta-perp-s41-btc-eth-sol-bnb) profile="$name" ;;
  cta-perp-top6) profile="cta-top6" ;; # Keep the existing live publisher and Kafka identity.
  *) echo '[ERROR] unknown Perp environment' >&2; exit 1 ;;
esac
unset CTA_MANAGER_API_URL CTA_MANAGER_API_URLS CTA_PUBLISH_TOKEN CTA_PUBLISH_TOKENS CTA_PERP_CPUS
[[ ! -f "$BASE_DIR/env.sh" ]] || source "$BASE_DIR/env.sh"
cpus="${CTA_PERP_CPUS:-}"
config="config/${profile//-/_}.toml"
if [[ "$action" == start ]]; then
  python3 - "$profile" "$BASE_DIR/$config" <<'PYTHON'
import os, sys, tomllib
profile, path = sys.argv[1:]
with open(path, 'rb') as f:
    cfg = tomllib.load(f)
if cfg['strategy_name'] != profile + '-bn-pos':
    sys.exit('Perp strategy does not match environment')
if os.getenv('CTA_MANAGER_API_URLS') or os.getenv('CTA_MANAGER_API_URL') != 'http://127.0.0.1:4191/manager/api':
    sys.exit('Perp publication requires the local jp-meta Manager gateway')
PYTHON
fi
echo "[PLAN] env=$BASE_DIR process=$name config=$config cpus=${cpus:-inherited} action=$action"
[[ "$execute" == --execute ]] || { echo '[DRY-RUN] no process changes'; exit 0; }
cd "$BASE_DIR"
source "$SCRIPT_DIR/process_match_lib.sh"
PMDAEMON_BIN="${PMDAEMON_BIN:-pmdaemon}"
command -v "$PMDAEMON_BIN" >/dev/null
if [[ "$action" == start ]]; then
  [[ -x "$BASE_DIR/$name" ]] || { echo "[ERROR] missing $BASE_DIR/$name" >&2; exit 1; }
  [[ -f "$BASE_DIR/$config" ]] || { echo "[ERROR] missing $BASE_DIR/$config" >&2; exit 1; }
fi
timeout -k 1s 45s "$PMDAEMON_BIN" delete "$name" >/dev/null 2>&1 || true
mapfile -t running < <(safe_find_running_pids "$name" "$BASE_DIR" "$config" || true)
[[ ${#running[@]} == 0 ]] || kill "${running[@]}" >/dev/null 2>&1 || true
if [[ "$action" == stop ]]; then echo "[INFO] stopped $name"; exit 0; fi
cfg_file="$(mktemp)"
trap 'rm -f "$cfg_file"' EXIT
python3 - "$cfg_file" "$name" "$BASE_DIR" "$config" <<'PY'
import json, os, sys
path, name, base, config = sys.argv[1:]
allowed = ('RUST_LOG', 'RUST_BACKTRACE', 'CTA_MANAGER_API_URL', 'CTA_MANAGER_API_URLS', 'CTA_PUBLISH_TOKEN', 'CTA_PUBLISH_TOKENS')
environment = {key: os.environ[key] for key in allowed if key in os.environ}
environment.setdefault('RUST_LOG', 'info')
with open(path, 'w') as output:
    json.dump({'apps': [{'name': name, 'script': f'{base}/{name}', 'args': ['--config', config], 'cwd': base, 'env': environment}]}, output)
PY
"$PMDAEMON_BIN" --config "$cfg_file" start --name "$name"
for _ in $(seq 20); do
  mapfile -t running < <(safe_find_running_pids "$name" "$BASE_DIR" "$config" || true)
  [[ ${#running[@]} == 0 ]] || break
  sleep 0.5
done
[[ ${#running[@]} == 1 ]] || { echo "[ERROR] expected one $name process, found ${#running[@]}" >&2; exit 1; }
[[ -z "$cpus" ]] || taskset -apc "$cpus" "${running[0]}" >/dev/null
echo "[INFO] started $name pid=${running[0]}"
