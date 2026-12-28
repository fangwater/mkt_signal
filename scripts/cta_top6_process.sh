#!/usr/bin/env bash
# Start or stop the per-symbol worker of this environment. Dry run without --execute.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
action="${1:-}"; execute="${2:-}"
[[ "$action" == start || "$action" == stop ]] || { echo 'Usage: cta_top6_process.sh start|stop [--execute]' >&2; exit 1; }
[[ -z "$execute" || "$execute" == --execute ]] || { echo "[ERROR] unknown option $execute" >&2; exit 1; }
[[ ! -f "$BASE_DIR/env.sh" ]] || source "$BASE_DIR/env.sh"
# Use an independent supervisor slot even for stop and dry-run.
name="${BASE_DIR##*/}"
case "$name" in
  cta-perp01|cta-perp02)
    config="config/${name/-/_}.toml"
    if [[ "$name" == cta-perp01 ]]; then cpus="${CTA_PERP01_CPUS:-}"
    else cpus="${CTA_PERP02_CPUS:-}"; fi
    unset CTA_MANAGER_API_URL CTA_MANAGER_API_URLS CTA_PUBLISH_TOKEN CTA_PUBLISH_TOKENS
    ;;
  *)
    if [[ "$name" == cta-perp* ]] || compgen -G "$BASE_DIR/config/cta_perp*.toml" >/dev/null; then
      echo 'Perp workers require a cta-perp01 or cta-perp02 environment' >&2
      exit 1
    fi
    name=cta-top6
    config=config/cta_top6.toml
    cpus="${CTA_TOP6_CPUS:-}"
    ;;
esac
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
