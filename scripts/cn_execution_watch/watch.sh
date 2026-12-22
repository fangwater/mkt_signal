#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
name=${PWD##*/}
case "${1:-check}" in
    check) exec ./python scripts/watch.py ;;
    run) exec ./python -u scripts/watch.py --execute ;;
    start|stop)
        [[ "${2:-}" == --execute ]] || { echo "Dry run: $1 $name"; exit 0; }
        pm2 jlist | ./python -c '
import json, sys
from pathlib import Path
for app in json.load(sys.stdin):
    if app["name"] == sys.argv[1] and Path(app["pm2_env"]["pm_cwd"]).resolve() != Path.cwd():
        raise SystemExit("refusing to change another environment")
' "$name"
        if [[ "$1" == start ]]; then
            ./python scripts/watch.py
            pm2 start "$PWD/scripts/watch.sh" --name "$name" --interpreter none \
                --restart-delay 10000 --output "$PWD/logs/output.log" --error "$PWD/logs/error.log" -- run
        else
            pm2 delete "$name"
        fi
        pm2 save >/dev/null
        ;;
    *) echo "Usage: $0 check | {start|stop} --execute" >&2; exit 1 ;;
esac
