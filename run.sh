#!/usr/bin/env bash
# run.sh — doris-bench entry point
#
# Usage:
#   ./run.sh build-image          Build the custom K6 Docker image
#   ./run.sh infra                Start InfluxDB, Grafana, and Kafka
#   ./run.sh setup                Create Doris tables, seed users, start Routine Load
#   ./run.sh ingest               Compile TS and run the ingest benchmark
#   ./run.sh query                Compile TS and run the query benchmark
#   ./run.sh all                  Compile TS, run ingest, then run query
#   ./run.sh teardown [--drop]    Stop Routine Load, truncate (or drop) tables

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

ENV_FILE="${ROOT_DIR}/config/bench.env"
[ -f "$ENV_FILE" ] || ENV_FILE="${ROOT_DIR}/config/bench.env.example"
# shellcheck source=/dev/null
set -a; source "$ENV_FILE"; set +a

INFLUXDB_ADDR="${INFLUXDB_ADDR:-http://localhost:8086}"
COMMAND="${1:-help}"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

build_ts() {
  echo "==> Compiling TypeScript..."
  npm --prefix "$ROOT_DIR" run build
  echo "    Done → dist/"
}

run_k6() {
  local script="$1"
  echo "==> Running K6: ${script}"
  docker run --rm \
    --network host \
    --env-file "$ENV_FILE" \
    -v "${ROOT_DIR}/dist:/scripts:ro" \
    doris-bench-k6 run \
    --out "influxdb=${INFLUXDB_ADDR}/k6" \
    "/scripts/${script}"
}

# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------

case "$COMMAND" in

  build-image)
    echo "==> Building Docker image: doris-bench-k6"
    docker build -t doris-bench-k6 "$ROOT_DIR"
    ;;

  infra)
    echo "==> Starting observability stack and Kafka..."
    docker compose -f "${ROOT_DIR}/docker-compose.yml" up -d influxdb grafana kafka
    echo ""
    echo "    Grafana:  http://localhost:3000"
    echo "    InfluxDB: http://localhost:8086"
    echo "    Kafka:    localhost:29092 (external)"
    echo ""
    echo "    Import K6 dashboard in Grafana: https://grafana.com/grafana/dashboards/2587"
    ;;

  setup)
    bash "${ROOT_DIR}/scripts/setup.sh"
    ;;

  ingest)
    build_ts
    run_k6 ingest_bench.js
    ;;

  query)
    build_ts
    run_k6 query_bench.js
    ;;

  all)
    build_ts
    run_k6 ingest_bench.js
    run_k6 query_bench.js
    ;;

  teardown)
    bash "${ROOT_DIR}/scripts/teardown.sh" "${2:-}"
    ;;

  help|*)
    cat <<'EOF'
doris-bench — Grafana K6 benchmark for Apache Doris

Commands:
  build-image   Build the custom K6 Docker image (includes xk6-kafka)
  infra         Start InfluxDB, Grafana, and Kafka via Docker Compose
  setup         Create Doris DB/tables, seed bench_users, start Routine Load
  ingest        Compile TypeScript and run the Kafka ingest benchmark
  query         Compile TypeScript and run the query benchmark
  all           Run ingest then query sequentially
  teardown      Stop Routine Load, truncate tables (--drop to remove DB)

Quick start:
  cp config/bench.env.example config/bench.env   # edit with your cluster addresses
  npm install                                     # install TypeScript build tools
  ./run.sh build-image                            # build K6 + xk6-kafka image
  ./run.sh infra                                  # start Kafka + Grafana
  ./run.sh setup                                  # prepare Doris schema
  ./run.sh ingest                                 # run ingest benchmark
  ./run.sh query                                  # run query benchmark
EOF
    ;;
esac
