#!/usr/bin/env bash
# Creates the topics (safe to repeat) and shows them.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
export JAVA_HOME=$PWD/jre LOG_DIR=$PWD/logs
kafka/bin/kafka-topics.sh --bootstrap-server 10.61.10.32:9092 --create --if-not-exists \
  --topic us-stock-sip --partitions 1 --replication-factor 1
kafka/bin/kafka-topics.sh --bootstrap-server 10.61.10.32:9092 --describe
