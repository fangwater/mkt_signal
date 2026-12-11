#!/usr/bin/env bash
set -euo pipefail
base=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
service=us-stocks-01.service
binary="$base/cta-us-stocks"
config="$base/config/us_stocks_01.json"
action=${1:-status}

if [[ $# -gt 2 || ( $# -eq 2 && $2 != --execute ) ]]; then
    printf '%s\n' 'usage: us_stocks_01_process.sh {check|preflight|install-service|start|stop|status} [--execute]' >&2
    exit 2
fi

case "$action" in
    check) exec "$binary" --config "$config" --check ;;
    preflight) exec "$binary" --config "$config" --preflight ;;
    status) exec systemctl --user status "$service" ;;
    install-service|start|stop) ;;
    *) printf 'unknown action %s\n' "$action" >&2; exit 2 ;;
esac

if [[ ${2:-} != --execute ]]; then
    printf '[DRY-RUN] env=%s action=%s role=L2-position-signals\n' "$base" "$action"
    exit 0
fi
if [[ "$base" != "$HOME/us-stocks-01" ]]; then
    printf '%s\n' 'systemd environment must be installed under ~/us-stocks-01' >&2
    exit 1
fi
case "$action" in
    install-service)
        install -D -m 644 "$base/scripts/systemd/$service" "$HOME/.config/systemd/user/$service"
        systemctl --user daemon-reload
        ;;
    start|stop) exec systemctl --user "$action" "$service" ;;
esac
