/**
 * Query Benchmark
 *
 * Three concurrent scenarios, each exercising a different query pattern:
 *
 *   point_query      — Fetch the latest event(s) for a specific user (key lookup).
 *   aggregate_query  — Per-region/category revenue rollup over the last hour.
 *   join_query       — Per-country/tier revenue requiring a join with bench_users.
 *
 * Prerequisites:
 *   Run ingest_bench.ts first (or alongside) to populate bench_events data.
 *   bench_users must be seeded via scripts/setup.sh before running this test.
 *
 * Key metrics emitted (tagged with { query_type }):
 *   doris_server_query_time_ms  — server-side execution time from Doris FE response
 *   doris_rows_returned         — rows returned per query
 *   doris_query_success         — ratio of successful queries
 *   doris_query_errors          — count of failed queries
 */

import { Options } from 'k6/options';
import { CONFIG } from './lib/config';
import { queryDoris } from './lib/doris';

// ---------------------------------------------------------------------------
// Test options
// ---------------------------------------------------------------------------

export const options: Options = {
  scenarios: {
    point_query: {
      executor: 'constant-vus',
      vus:      CONFIG.query.vusPoint,
      duration: CONFIG.query.duration,
      exec:     'pointQuery',
    },
    aggregate_query: {
      executor: 'constant-vus',
      vus:      CONFIG.query.vusAggregate,
      duration: CONFIG.query.duration,
      exec:     'aggregateQuery',
    },
    join_query: {
      executor: 'constant-vus',
      vus:      CONFIG.query.vusJoin,
      duration: CONFIG.query.duration,
      exec:     'joinQuery',
    },
  },

  thresholds: {
    // Server-side query time thresholds per query type
    'doris_server_query_time_ms{query_type:point}':      ['p(95)<500'],
    'doris_server_query_time_ms{query_type:aggregate}':  ['p(95)<5000'],
    'doris_server_query_time_ms{query_type:join}':       ['p(95)<10000'],

    // At least 99% of queries must succeed
    'doris_query_success': ['rate>0.99'],
  },
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function randomUserId(): number {
  return Math.floor(Math.random() * CONFIG.ingest.userPoolSize) + 1;
}

// ---------------------------------------------------------------------------
// Query functions
// ---------------------------------------------------------------------------

/**
 * pointQuery — single-partition key lookup.
 *
 * Retrieves the 10 most recent events for a random user_id.
 * Tests Doris's ability to handle high-concurrency key-based lookups.
 */
export function pointQuery(): void {
  queryDoris(
    `SELECT event_id, event_type, category, amount, ts
     FROM ${CONFIG.doris.db}.bench_events
     WHERE user_id = ${randomUserId()}
     ORDER BY ts DESC
     LIMIT 10`,
    'point',
  );
}

/**
 * aggregateQuery — group-by aggregation over a time window.
 *
 * Computes per-region, per-category revenue and event counts for the last hour.
 * Tests Doris's vectorised aggregation performance on a large scan.
 */
export function aggregateQuery(): void {
  queryDoris(
    `SELECT
       region,
       category,
       COUNT(*)        AS event_count,
       SUM(amount)     AS total_amount,
       AVG(amount)     AS avg_amount,
       MAX(amount)     AS max_amount
     FROM ${CONFIG.doris.db}.bench_events
     WHERE ts >= DATE_SUB(NOW(), INTERVAL 1 HOUR)
     GROUP BY region, category
     ORDER BY total_amount DESC
     LIMIT 50`,
    'aggregate',
  );
}

/**
 * joinQuery — fact-to-dimension join with aggregation.
 *
 * Joins bench_events with bench_users to produce a per-country, per-tier
 * revenue summary for the last 30 minutes.
 * Tests join performance, broadcast join optimization, and aggregation.
 */
export function joinQuery(): void {
  queryDoris(
    `SELECT
       u.country,
       u.tier,
       COUNT(e.event_id)  AS event_count,
       SUM(e.amount)      AS total_amount,
       AVG(e.amount)      AS avg_amount
     FROM ${CONFIG.doris.db}.bench_events e
     JOIN ${CONFIG.doris.db}.bench_users  u ON e.user_id = u.user_id
     WHERE e.ts >= DATE_SUB(NOW(), INTERVAL 30 MINUTE)
       AND e.event_type = 'purchase'
     GROUP BY u.country, u.tier
     ORDER BY total_amount DESC
     LIMIT 50`,
    'join',
  );
}
