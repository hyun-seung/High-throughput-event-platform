#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${LAB_DB_PASSWORD:?Set LAB_DB_PASSWORD in the current shell}"
dc() { docker compose -f compose.yaml "$@"; }
dc up -d --wait --wait-timeout 180
dc exec -T postgres psql -X -v ON_ERROR_STOP=1 -U eventlab -d eventlab < schema.sql
topics() {
  dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 "$@"
}
for topic in lab.input.v1 lab.ready.v1 lab.conflict.v1; do
  topics --create --if-not-exists --topic "$topic" --partitions 6 --replication-factor 1
  topics --describe --topic "$topic"
done
dc exec -T redis redis-cli ping
dc exec -T postgres psql -X -U eventlab -d eventlab -c "SELECT schemaname, tablename FROM pg_tables WHERE schemaname IN ('processing','catalog','results','history') ORDER BY 1,2;"
