#!/usr/bin/env bash
# scripts/setup.sh
#
# Idempotent setup script. Run once before starting the benchmark.
# Steps:
#   1. Create Doris database + tables
#   2. Create Kafka topic
#   3. Seed bench_users dimension table via Doris Stream Load
#   4. Create Doris Routine Load job for Kafka → bench_events

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

# ---------------------------------------------------------------------------
# Load config
# ---------------------------------------------------------------------------
ENV_FILE="${ROOT_DIR}/config/bench.env"
if [ ! -f "$ENV_FILE" ]; then
  ENV_FILE="${ROOT_DIR}/config/bench.env.example"
  echo "[warn] config/bench.env not found — using bench.env.example"
fi
# shellcheck source=/dev/null
set -a; source "$ENV_FILE"; set +a

: "${DORIS_FE_HOST:?}"
: "${DORIS_FE_HTTP_PORT:?}"
: "${DORIS_DB:?}"
: "${DORIS_USER:?}"
: "${KAFKA_BROKERS:?}"
: "${KAFKA_TOPIC:?}"

# ---------------------------------------------------------------------------
# Helper: execute SQL via Doris FE HTTP API
# Usage: doris_sql <sql> [<db>]
# ---------------------------------------------------------------------------
doris_sql() {
  local sql="$1"
  local db="${2:-information_schema}"
  local url="http://${DORIS_FE_HOST}:${DORIS_FE_HTTP_PORT}/api/query/internal/${db}"

  local response
  response=$(
    printf '%s' "$sql" \
    | jq -Rs '{stmt: .}' \
    | curl -sf \
        -u "${DORIS_USER}:${DORIS_PASSWORD:-}" \
        -X POST \
        -H "Content-Type: application/json" \
        "$url" \
        -d @-
  )

  local code
  code=$(echo "$response" | jq -r '.code // 1')
  if [ "$code" != "0" ]; then
    echo "[error] Doris SQL failed (db=${db}):"
    echo "  SQL: ${sql:0:120}"
    echo "  Response: $response"
    return 1
  fi
  echo "$response"
}

# ---------------------------------------------------------------------------
# 1. Create database and tables
# ---------------------------------------------------------------------------
echo "==> Creating database: ${DORIS_DB}"
doris_sql "CREATE DATABASE IF NOT EXISTS \`${DORIS_DB}\`" "information_schema" > /dev/null

echo "==> Creating tables..."
# Split schema file on ';' and run each non-empty statement
while IFS= read -r -d '' stmt; do
  stmt="${stmt// /}"          # trim leading whitespace
  stmt="${stmt##$'\n'}"
  [[ -z "$stmt" ]] && continue
  doris_sql "$stmt" "${DORIS_DB}" > /dev/null
done < <(tr '\n' ' ' < "${ROOT_DIR}/schema/01_tables.sql" \
         | tr ';' '\0')
echo "    Tables created."

# ---------------------------------------------------------------------------
# 2. Create Kafka topic
# ---------------------------------------------------------------------------
echo "==> Creating Kafka topic: ${KAFKA_TOPIC} (partitions=${KAFKA_PARTITIONS:-8})"
if docker compose -f "${ROOT_DIR}/docker-compose.yml" ps kafka --quiet 2>/dev/null | grep -q .; then
  docker compose -f "${ROOT_DIR}/docker-compose.yml" exec -T kafka \
    kafka-topics --bootstrap-server "kafka:9092" \
    --create \
    --if-not-exists \
    --topic "${KAFKA_TOPIC}" \
    --partitions "${KAFKA_PARTITIONS:-8}" \
    --replication-factor 1
  echo "    Topic created via Docker Compose."
else
  echo "    [warn] Kafka container not found in Docker Compose — topic creation skipped."
  echo "    Create it manually: kafka-topics.sh --bootstrap-server ${KAFKA_BROKERS} ..."
fi

# ---------------------------------------------------------------------------
# 3. Seed bench_users
# ---------------------------------------------------------------------------
SEED_COUNT="${USER_POOL_SIZE:-100000}"
echo "==> Seeding bench_users (${SEED_COUNT} rows)..."

python3 - <<PYEOF | curl -sf \
    -X PUT \
    -u "${DORIS_USER}:${DORIS_PASSWORD:-}" \
    -H "format: json" \
    -H "strip_outer_array: false" \
    -H "label: bench-seed-users-$(date +%s)" \
    -L \
    --data-binary @- \
    "http://${DORIS_FE_HOST}:${DORIS_FE_HTTP_PORT}/api/${DORIS_DB}/bench_users/_stream_load" \
  | jq -r '"    Stream Load: Status=\(.Status) LoadedRows=\(.NumberLoadedRows // "?")"'

import json, random, sys

count    = int(sys.argv[1]) if len(sys.argv) > 1 else ${SEED_COUNT}
countries = ['US','UK','DE','FR','JP','CN','BR','IN','CA','AU']
tiers     = ['bronze','silver','gold','platinum']

for i in range(1, count + 1):
    print(json.dumps({
        'user_id':    i,
        'username':   f'user_{i}',
        'age':        random.randint(18, 70),
        'country':    random.choice(countries),
        'tier':       random.choice(tiers),
        'created_at': '2024-01-01 00:00:00',
    }))
PYEOF

# ---------------------------------------------------------------------------
# 4. Create Routine Load job
# ---------------------------------------------------------------------------
echo "==> Creating Routine Load job..."

# Stop any existing job first (ignore errors if it doesn't exist)
doris_sql "STOP ROUTINE LOAD FOR \`${DORIS_DB}\`.bench_events_load" "${DORIS_DB}" > /dev/null 2>&1 || true

# Substitute env vars into the SQL template, then execute
routine_load_sql=$(
  KAFKA_BROKERS="$KAFKA_BROKERS" KAFKA_TOPIC="$KAFKA_TOPIC" \
  envsubst < "${ROOT_DIR}/schema/02_routine_load.sql"
)

# Execute only the CREATE ROUTINE LOAD statement (skip comments)
create_stmt=$(
  echo "$routine_load_sql" \
  | grep -v '^--' \
  | tr '\n' ' ' \
  | sed 's/;.*/;/'
)
doris_sql "$create_stmt" "${DORIS_DB}" > /dev/null
echo "    Routine Load job created."

# ---------------------------------------------------------------------------
echo ""
echo "Setup complete. Run './run.sh ingest' to start the ingest benchmark."
