#!/usr/bin/env bash
# 安装在 ~/fair_cross/scripts/ 下。前台限时运行，只有 --execute 允许订单发送。
set -euo pipefail
umask 077
if [[ ${FAIR_TRIAL_ENV:-} != clean ]]; then
    exec /usr/bin/env -i HOME="$HOME" USER="$(id -un)" PATH=/usr/local/bin:/usr/bin:/bin \
        FAIR_TRIAL_ENV=clean /usr/bin/bash "$0" "$@"
fi
cd "$(dirname "$0")/.."
source ./env.sh
[[ $# -eq 1 || $# -eq 2 ]] || exit 2
[[ $1 =~ ^run/trial\.[[:alnum:]]{8}$ ]] || exit 2
d="$PWD/$1"
[[ -O $d && ! -L $d && -x $d/pre_trade ]] || exit 2
mode=${2:---dry-run}
case "$mode" in
    --dry-run) label=check; args=(--seconds 12); readonly_flag=1 ;;
    --check-warmup) label=warmup; args=(--seconds 150); readonly_flag=1 ;;
    --execute) label=trial; args=(--seconds 900 --execute); readonly_flag=0 ;;
    *) exit 2 ;;
esac
(cd "$d" && sha256sum -c SHA256SUMS >/dev/null)
cmp -s "$d/symbols.json" "$HOME/tf_mkt/config/symbols.json"
(cd "$HOME/cross_tradfi" && sha256sum -c SHA256SUMS >/dev/null)
run=$(cat "$d/run.id")
[[ "$run" =~ ^[1-9][0-9]{14,18}$ ]] || exit 2
export IPC_NAMESPACE=cross_tradfi TRADE_ENGINE_EXEC_BACKEND_MAP=binance=rapidx
selector=$(cd "$HOME/cross_tradfi"; source ./account.env >/dev/null 2>&1; printf '%s' "$LTP_PORTFOLIO_ID")
[[ "$selector" =~ ^[0-9]{1,64}$ ]] || exit 2
export LTP_PORTFOLIO_ID="$selector"
export TRADE_ENGINE_READ_ONLY="$readonly_flag"
attest() (
    set -eu
    cd "$HOME/cross_tradfi"
    set -a
    source ./account.env >/dev/null 2>&1
    set +a
    python3 -I -B "$d/read.py" --read-account --attest-run "$run" "$@" > "$d/flat.tmp" || exit 1
    mv "$d/flat.tmp" "$d/flat.json"
)
[[ ! -e $d/STOP && ! -e $d/consumed ]] || exit 2
if [[ $mode == --execute ]];then
    [[ -f $d/check.passed ]]
    (cd "$HOME/cross_tradfi";source ./env.sh >/dev/null 2>&1; [[ $TRADE_ENGINE_READ_ONLY == 0 && $IPC_NAMESPACE == cross_tradfi ]])
    mkdir "$d/consumed"
fi
attest 2>"$d/$label.before.err"
cp "$d/flat.json" "$d/$label.before.json"
# 仅签名 GET 进程读取凭证。策略进程只得到 portfolio selector。
taskset -c "$SIDE_CPUS" "$d/pre_trade" --fair-cross trial --directory "$d" "${args[@]}" > "$d/$label.jsonl" 2>"$d/$label.log" &
worker=$!
trap 'touch "$d/STOP"' INT TERM HUP
next=$((SECONDS + 15))
while kill -0 "$worker" 2>/dev/null;do
    sleep 1 || true
    # 与定时核验共用一个签名 GET 进程。只合并请求，核验失败不能移动策略有效期。
    if [[ -f $d/renew.request || $SECONDS -ge $next ]] && kill -0 "$worker" 2>/dev/null;then
        rm -f -- "$d/renew.request"
        next=$((SECONDS + 15))
        if ! (set -e;attest --inventory-plan "$d/session.json") 2>>"$d/$label.refresh.err";then echo "fresh account check unavailable" >> "$d/$label.refresh.err";fi
    fi
done
rc=0
wait "$worker" || rc=$?
# 只确认已经为空，不做额外撤单、清仓、改模式或转账。
# Gate 合约的持仓和挂单可能先归零，统一账户的 IM 稍后刷新。只在合约为空、
# 未结量和债务为零、仅统一 IM 滞后时重复签名读，绝不延长交易时间。
for attempt in {1..36};do
    if attest 2>"$d/$label.after.err"; then break;fi
    [[ $attempt -lt 36 ]] && grep -qx 'ValueError: Gate initial margin pending' "$d/$label.after.err" || exit 1
    printf '%d\n' "$attempt" >>"$d/$label.margin-pending"
    sleep 5
done
cp "$d/flat.json" "$d/$label.after.json"
[[ $rc == 0 ]] || exit "$rc"
if [[ $mode == --dry-run ]];then touch "$d/check.passed";fi
echo "$label finished; independent flat check passed"
