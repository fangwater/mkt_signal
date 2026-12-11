#!/usr/bin/env bash
set -euo pipefail
if [[ $# -ne 1 ]]; then
    printf '%s\n' 'usage: package_us_stocks_01.sh OUTPUT.tar.gz' >&2
    exit 2
fi
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
output=$(realpath -m -- "$1")
binary="$repo/target/release/cta-us-stocks"
if [[ ! -x "$binary" ]]; then
    printf '%s\n' 'build with cargo build --release --locked --features us-stocks --bin cta-us-stocks' >&2
    exit 1
fi
stage=$(mktemp -d)
temporary=$(mktemp -- "${output}.XXXXXX")
trap 'rm -r -- "$stage"; rm -- "$temporary" 2>/dev/null || true' EXIT
env_dir="$stage/us-stocks-01"
install -D -m 755 "$binary" "$env_dir/cta-us-stocks"
install -D -m 644 "$repo/config/us_stocks_01.json" "$env_dir/config/us_stocks_01.json"
install -D -m 755 "$repo/scripts/us_stocks_01_process.sh" "$env_dir/scripts/us_stocks_01_process.sh"
install -D -m 644 "$repo/scripts/systemd/us-stocks-01.service" "$env_dir/scripts/systemd/us-stocks-01.service"
install -D -m 644 "$repo/crates/us_stocks_position/proto/position_snapshot.proto" "$env_dir/proto/position_snapshot.proto"
install -D -m 644 "$repo/src/cta_us_stocks/position_schema.sql" "$env_dir/sql/position_schema.sql"
(cd "$env_dir" && sha256sum cta-us-stocks config/us_stocks_01.json scripts/us_stocks_01_process.sh scripts/systemd/us-stocks-01.service proto/position_snapshot.proto sql/position_schema.sql > SHA256SUMS)
tar -C "$stage" -czf "$temporary" us-stocks-01
mv -f -- "$temporary" "$output"
