#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
source ./env.sh
sha256sum --quiet -c SHA256SUMS
[[ -r "$HOME/cross_tradfi/account.env" ]] || exit 1
for name in fair_cross_state fair_cross_viz; do
    [[ ! -e "$HOME/.pmdaemon/$name.json" ]] || { echo "$name already registered" >&2; exit 1; }
done
for exe in cross_account_monitor cross_trade_engine; do
    pid=$(pgrep -x -u "$(id -u)" "${exe:0:15}")
    [[ "$(readlink "/proc/$pid/exe")" = "$HOME/cross_tradfi/$exe" ]] || exit 1
    [[ "$(readlink "/proc/$pid/cwd")" = "$HOME/cross_tradfi" ]] || exit 1
    # 引擎和旁路权限分离。旁路在 run.sh 强制只读并清空继承环境。
    grep -zExq 'TRADE_ENGINE_READ_ONLY=(0|1)' "/proc/$pid/environ" || exit 1
    grep -zFxq CROSS_EXCHANGES=binance,gate,bitget "/proc/$pid/environ" || exit 1
    grep -zFxq TRADE_ENGINE_EXEC_BACKEND_MAP=binance=rapidx "/proc/$pid/environ" || exit 1
    grep -zFxq IPC_NAMESPACE=cross_tradfi "/proc/$pid/environ" || exit 1
done
for exe in pre_trade fair_cross_viz; do
    for pid in $(pgrep -x -u "$(id -u)" "$exe" || true); do
        if [[ "$(readlink "/proc/$pid/exe")" = "$PWD/$exe" ]]; then
            echo "already running $exe" >&2; exit 1
        fi
    done
done
if ss -H -ltn "sport = :$VIZ_PORT" | grep -q . ; then echo 'port in use' >&2; exit 1; fi
for name in fair_cross_state fair_cross_viz; do
    pmdaemon start --name "$name" --cwd "$PWD" /usr/bin/bash -- "$PWD/scripts/run.sh" "$name"
done
