#!/usr/bin/env bash
# Foreground broker, started by PM2. Formats the data directory on first use only.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
export JAVA_HOME=$PWD/jre LOG_DIR=$PWD/logs
export KAFKA_HEAP_OPTS="-Xms1g -Xmx1g"
ulimit -n "$(ulimit -Hn)"
if [[ ! -f data/meta.properties ]]; then
  kafka/bin/kafka-storage.sh format --standalone -t "$(kafka/bin/kafka-storage.sh random-uuid)" \
    -c config/server.properties
fi
exec kafka/bin/kafka-server-start.sh config/server.properties
