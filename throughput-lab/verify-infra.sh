#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${LAB_DB_PASSWORD:?Set LAB_DB_PASSWORD}"
evidence=".test-results/infra-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$evidence"
dc() { docker compose -f compose.yaml "$@"; }
snapshot() {
  dc exec -T postgres psql -X -At -v ON_ERROR_STOP=1 -U eventlab -d eventlab -c \
    "SELECT policy_id,revision,enabled,xmin FROM catalog.policies ORDER BY 1; SELECT schemaname,tablename FROM pg_tables WHERE schemaname IN ('processing','catalog','history','results') ORDER BY 1,2; SELECT 'originals',count(*) FROM processing.events UNION ALL SELECT 'completions',count(*) FROM history.completions ORDER BY 1;" > "$evidence/policy-schema-$1.txt"
  dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic 'lab\..*' > "$evidence/topics-$1.txt"
}
bash setup.sh > "$evidence/setup-1.log" 2>&1
snapshot before
# Only the independent Compose project. Deliberately retain both named volumes.
dc down > "$evidence/restart.log" 2>&1
bash setup.sh > "$evidence/setup-2.log" 2>&1
snapshot after
diff -u "$evidence/policy-schema-before.txt" "$evidence/policy-schema-after.txt"
diff -u "$evidence/topics-before.txt" "$evidence/topics-after.txt"
echo "PASS: schema/policy rows/topic IDs/partitions survived; $evidence"
