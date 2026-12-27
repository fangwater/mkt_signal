#!/usr/bin/env bash
# No key material is exported to either process.
set -euo pipefail
umask 077
# 清除 supervisor 继承的环境，只保留启动所需字段。读取 selector 之前完成。
if [[ ${FAIR_OBSERVER_ENV:-} != clean ]]; then
    exec /usr/bin/env -i HOME="$HOME" USER="$(id -un)" PATH=/usr/local/bin:/usr/bin:/bin \
        FAIR_OBSERVER_ENV=clean /usr/bin/bash "$0" "$@"
fi
cd "$(dirname "$0")/.."
source ./env.sh
mkdir -p run
case "$1" in
  fair_cross_state)
    [[ "$#" == 1 ]] || exit 2
    # Keep the private stream selector out of logs, arguments and dashboard files.
    portfolio=$(sed -nE 's/^[[:space:]]*(export[[:space:]]+)?LTP_PORTFOLIO_ID=["'\'']?([0-9]+)["'\'']?[[:space:]]*(#.*)?$/\2/p' "$HOME/cross_tradfi/account.env")
    [[ $portfolio =~ ^[0-9]{1,64}$ ]] || { echo "missing portfolio selector" >&2; exit 1; }
    export LTP_PORTFOLIO_ID=$portfolio
    export IPC_NAMESPACE=cross_tradfi TRADE_ENGINE_READ_ONLY=1 TRADE_ENGINE_EXEC_BACKEND_MAP=binance=rapidx
    exec taskset -c "$SIDE_CPUS" ./pre_trade --fair-cross observe \
      --snapshot run/accounts.json --reference-capital "$REFERENCE_CAPITAL" --gate-equity-query
    ;;
  fair_cross_viz)
    [[ "$#" == 1 ]] || exit 2
    exec taskset -c "$SIDE_CPUS" ./fair_cross_viz --account-state run/accounts.json --port "$VIZ_PORT"
    ;;
  *) exit 2 ;;
esac
