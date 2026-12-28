#!/usr/bin/env bash
# Changes the US tickers everywhere: Redis on jp-meta (mkt_us_sip), then the file of the Kafka
# node. Runs on 172.16.30.42, the only host that reaches both; neither process restarts.
#   symbols.sh add XLF IBB | remove XLF | show | candidates | sync
set -euo pipefail
market=${US_SIP_HOST:-jp-meta-elvpn}
node=${US_KAFKA_HOST:-u171@10.61.10.32}
ssh_node=(ssh -o BatchMode=yes -o IdentitiesOnly=yes -i "$HOME/.ssh/id_rsa" "$node")
list=/mnt/data/fanghaizhou/us-stock-kafka/config/us_symbols.json
[[ ${1:-} == sync ]] || ssh -o BatchMode=yes "$market" mkt_us_sip/scripts/symbols.sh "$@"
case ${1:-} in add | remove | sync) ;; *) exit 0 ;; esac
json=$(ssh -o BatchMode=yes "$market" mkt_us_sip/scripts/symbols.sh json)
python3 -c 'import json,sys; assert json.load(sys.stdin)' <<<"$json"
"${ssh_node[@]}" "cat >$list.part && mv $list.part $list" <<<"$json"
echo "both hosts updated"
