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
[[ $# -eq 1 || $# -eq 2 || ( $# -eq 4 && $2 == --execute ) ]] || exit 2
[[ $1 =~ ^run/trial\.[[:alnum:]]{8}$ ]] || exit 2
d="$PWD/$1"
[[ -O $d && ! -L $d && -x $d/pre_trade ]] || exit 2
mode=${2:---dry-run}
case "$mode" in
    --dry-run) label=check; args=(--seconds 12); readonly_flag=1 ;;
    --check-warmup) label=warmup; args=(--seconds 150); readonly_flag=1 ;;
    --check-decisions) label=preview; args=(--seconds 180 --preview); readonly_flag=1 ;;
    --execute)
        # 可选参数只收紧本次预算。启动核空、文件校验和一次性消费均照常执行。
        seconds=${3-900}
        episodes=${4-3}
        [[ $seconds =~ ^[1-9][0-9]{0,2}$ && $seconds -le 900 && $episodes =~ ^[1-3]$ ]] || exit 2
        label=trial; args=(--seconds "$seconds" --max-episodes "$episodes" --execute); readonly_flag=0 ;;
    *) exit 2 ;;
esac
(cd "$d" && sha256sum -c SHA256SUMS >/dev/null)
grep -Eq '^[[:xdigit:]]{64} [ *](\./)?online\.json$' "$d/SHA256SUMS"
if grep -q '"discovery.json"' "$d/online.json"; then
    grep -Eq '^[[:xdigit:]]{64} [ *](\./)?discovery\.json$' "$d/SHA256SUMS"
fi
# SIP 模型与映射同包校验，包含模型与计划的提前启用检查。
if grep -q '"us"[[:space:]]*:' "$d/online.json"; then
    for part in release mapping baselines; do
        grep -Eq "^[[:xdigit:]]{64} [ *](\./)?sip-$part\.json$" "$d/SHA256SUMS"
    done
fi
# 只按已校验 session 选择模型。模型开关不决定 --execute、资金和交易权限。
if [[ -f "$d/execution-models.json" ]]; then
    grep -Eq '^[[:xdigit:]]{64} [ *](\./)?execution-models\.json$' "$d/SHA256SUMS"
    args+=(--execution-models "$d/execution-models.json")
fi
grep -Eq '^[[:xdigit:]]{64} [ *](\./)?session\.json$' "$d/SHA256SUMS"
apply=$(python3 -I -B -c 'import json,sys
mode=json.load(open(sys.argv[1])).get("apply_execution_models",False)
if type(mode) is not bool: raise ValueError("invalid execution mode")
print(int(mode))' "$d/session.json")
if [[ "$apply" == 1 ]]; then
    [[ -f "$d/execution-models.json" ]]
    args+=(--apply-execution-models)
fi
if [[ -f "$d/decision-plan.json" ]]; then
    [[ -f "$d/execution-models.json" ]]
    grep -Eq '^[[:xdigit:]]{64} [ *](\./)?decision-plan\.json$' "$d/SHA256SUMS"
    args+=(--decision-plan "$d/decision-plan.json")
fi
if [[ -f "$d/spread-plan.json" ]]; then
    [[ -f "$d/execution-models.json" ]]
    grep -Eq '^[[:xdigit:]]{64} [ *](\./)?spread-plan\.json$' "$d/SHA256SUMS"
    args+=(--spread-plan "$d/spread-plan.json")
fi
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
while kill -0 "$worker" 2>/dev/null;do
    sleep 1 || true
    # 首个就绪价核空，随后仅在成交净量归零时按事件核账。请求不包含交易权限。
    if [[ $mode == --execute && -f $d/audit.request ]] && kill -0 "$worker" 2>/dev/null;then
        rm -f -- "$d/audit.request"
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
