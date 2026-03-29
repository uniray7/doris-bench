#!/usr/bin/env bash
# scripts/teardown.sh
#
# Clean up benchmark artifacts.
#
# Usage:
#   ./scripts/teardown.sh           # Stop Routine Load, truncate tables
#   ./scripts/teardown.sh --drop    # Also drop the bench_db database

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

ENV_FILE="${ROOT_DIR}/config/bench.env"
[ -f "$ENV_FILE" ] || ENV_FILE="${ROOT_DIR}/config/bench.env.example"
# shellcheck source=/dev/null
set -a; source "$ENV_FILE"; set +a

DROP_DB=false
[[ "${1:-}" == "--drop" ]] && DROP_DB=true

doris_sql() {
  local sql="$1"
  local db="${2:-${DORIS_DB}}"
  printf '%s' "$sql" \
  | jq -Rs '{stmt: .}' \
  | curl -sf \
      -u "${DORIS_USER}:${DORIS_PASSWORD:-}" \
      -X POST \
      -H "Content-Type: application/json" \
      "http://${DORIS_FE_HOST}:${DORIS_FE_HTTP_PORT}/api/query/internal/${db}" \
      -d @- \
  | jq -r 'if .code == 0 then "ok" else "ERROR: \(.msg)" end'
}

# ---------------------------------------------------------------------------
echo "==> Stopping Routine Load job..."
doris_sql "STOP ROUTINE LOAD FOR \`${DORIS_DB}\`.bench_events_load" || echo "    (job may not exist — skipping)"

if $DROP_DB; then
  echo "==> Dropping database ${DORIS_DB}..."
  doris_sql "DROP DATABASE IF EXISTS \`${DORIS_DB}\`" "information_schema"
else
  echo "==> Truncating tables (use --drop to remove the database entirely)..."
  doris_sql "TRUNCATE TABLE \`${DORIS_DB}\`.bench_events"
  doris_sql "TRUNCATE TABLE \`${DORIS_DB}\`.bench_users"
fi

# Delete Kafka topic if the container is running
echo "==> Deleting Kafka topic: ${KAFKA_TOPIC}..."
if docker compose -f "${ROOT_DIR}/docker-compose.yml" ps kafka --quiet 2>/dev/null | grep -q .; then
  docker compose -f "${ROOT_DIR}/docker-compose.yml" exec -T kafka \
    kafka-topics --bootstrap-server "kafka:9092" \
    --delete --if-exists --topic "${KAFKA_TOPIC}" && echo "    Topic deleted."
else
  echo "    Kafka container not running — skipping topic deletion."
fi

echo ""
echo "Teardown complete."
