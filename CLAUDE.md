# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build

```bash
npm install                # install TypeScript + esbuild dev deps
npm run build              # compile src/**/*.ts → dist/*.js
npm run build:watch        # recompile on change
npm run typecheck          # type-check without emitting
```

The compiled output (`dist/`) is what K6 actually executes. Always rebuild after editing TypeScript source.

## Running benchmarks

```bash
# One-time Docker image build (K6 + xk6-kafka extension)
./run.sh build-image

# Start local observability stack (Kafka, InfluxDB, Grafana)
./run.sh infra

# Prepare Doris schema + seed data (run once per clean environment)
./run.sh setup

# Run benchmarks
./run.sh ingest    # Kafka producer + latency monitor
./run.sh query     # point / aggregate / join queries
./run.sh all       # ingest then query sequentially

# Cleanup
./run.sh teardown [--drop]
```

Without Docker, run K6 directly after building:
```bash
k6 run --out influxdb=http://localhost:8086/k6 dist/ingest_bench.js
```

## Architecture

### TypeScript → K6 pipeline

`src/` contains TypeScript source; `esbuild` bundles each entry point into a self-contained ESM file under `dist/`. K6 built-ins (`k6`, `k6/*`) and the xk6-kafka extension (`k6/x/*`) are marked external — they are resolved at runtime by the custom K6 binary, not bundled.

The custom K6 binary is built in `Dockerfile` (stage `k6-builder`) using `xk6 build --with github.com/mostafa/xk6-kafka`.

### Config flow

All tuneable parameters live in `config/bench.env` (copy from `bench.env.example`). `src/lib/config.ts` reads `__ENV` at K6 init time and exports a single typed `CONFIG` object consumed by all scripts. The Doris auth header is Base64-encoded once in `config.ts`; never re-encoded per request.

### Ingest benchmark (`src/ingest_bench.ts`)

Two K6 scenarios run concurrently:
- **`producer`** — `ramping-vus` executor; each VU produces a batch of `CONFIG.ingest.batchSize` JSON messages per iteration using a module-level `Writer` (one connection per VU, reused across iterations).
- **`latency_monitor`** — `constant-arrival-rate` at 1 req/10 s; calls `measureIngestLatency()` which queries Doris to compute `server NOW() − kafka_produce_ts` for rows ingested in the last 120 s.

End-to-end latency works because every Kafka message embeds `kafka_produce_ts` (epoch ms) and the `bench_events` table has an `ingest_ts DATETIME(3) DEFAULT CURRENT_TIMESTAMP` column set by Doris at ingest time.

### Query benchmark (`src/query_bench.ts`)

Three `constant-vus` scenarios run concurrently against the Doris FE HTTP API (`POST /api/query/internal/{db}`):
- **`pointQuery`** — key lookup by `user_id`, `ORDER BY ts DESC LIMIT 10`
- **`aggregateQuery`** — `GROUP BY region, category` with `SUM/AVG/COUNT` over the last hour
- **`joinQuery`** — `bench_events JOIN bench_users` aggregated by `country, tier` over 30 min

### Doris HTTP client (`src/lib/doris.ts`)

`queryDoris(stmt, queryType)` posts to `/api/query/internal/{db}`, extracts `data.time` (server execution ms) from the response, and emits it as the `doris_server_query_time_ms` Trend metric tagged with `query_type`. This tag enables per-query-type thresholds and Grafana splits.

### Schema

`bench_events` uses Doris `DUPLICATE KEY` model (append-only, no dedup) with dynamic daily partitioning on `ts`. `bench_users` uses `UNIQUE KEY` (dimension, pre-seeded). `schema/02_routine_load.sql` contains `${KAFKA_BROKERS}` / `${KAFKA_TOPIC}` placeholders substituted by `envsubst` in `scripts/setup.sh`.

### Observability

K6 pushes metrics to InfluxDB v1.8 via `--out influxdb=`. Grafana is auto-provisioned with the InfluxDB datasource (`grafana/provisioning/datasources/influxdb.yaml`). Import Grafana dashboard ID **2587** for the standard K6 view.
