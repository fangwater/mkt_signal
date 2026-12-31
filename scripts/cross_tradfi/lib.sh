# Sourced by start.sh and stop.sh, after env.sh and with $base set.
# Several deployments can run on one host: each looks only at its own directory.

managed_name() { echo "$1${CROSS_PROCESS_SUFFIX:-}"; }

# PIDs of this deployment's program $1.
running() {
  local pid
  # pgrep -x compares at most 15 characters.
  for pid in $(pgrep -x "${1:0:15}" || true); do
    if [[ $(readlink "/proc/$pid/cwd" 2>/dev/null) == "$(readlink -f "$base")" ]]; then echo "$pid"; fi
  done
}
