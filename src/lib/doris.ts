import http from 'k6/http';
import { check } from 'k6';
import { Trend, Counter, Rate } from 'k6/metrics';
import { CONFIG } from './config';

// ---------------------------------------------------------------------------
// Custom metrics
// ---------------------------------------------------------------------------

/**
 * Server-side execution time reported in the Doris FE response (data.time, ms).
 * Tagged with { query_type } so Grafana/InfluxDB can split by point/aggregate/join.
 */
export const dorisServerQueryTime = new Trend('doris_server_query_time_ms', true);

/** Total rows returned across all successful queries. */
export const dorisRowsReturned = new Counter('doris_rows_returned');

/** Counts HTTP errors or Doris non-zero status codes. */
export const dorisQueryErrors = new Counter('doris_query_errors');

/** Ratio of successful queries — use in thresholds. */
export const dorisQuerySuccess = new Rate('doris_query_success');

/**
 * End-to-end ingest latency (ms).
 * Approximated as: Doris server NOW() − kafka_produce_ts of recently ingested rows.
 * This is an upper bound (measures visibility delay, not exactly ingest completion).
 */
export const ingestE2eLatency = new Trend('ingest_e2e_latency_ms', true);

// ---------------------------------------------------------------------------
// Doris FE HTTP client
// ---------------------------------------------------------------------------

// Pre-build URL and headers once (init context, runs once per VU).
const QUERY_URL = `${CONFIG.doris.baseUrl}/api/query/internal/${CONFIG.doris.db}`;
const HEADERS   = {
  'Content-Type': 'application/json',
  'Authorization': CONFIG.doris.authHeader,
};

export interface QueryResult {
  ok:     boolean;
  rows:   number;
  timeMs: number;
  /** Raw result rows as returned by Doris — each row is an array of values */
  data:   unknown[][];
}

/**
 * Execute a SQL statement via the Doris FE HTTP API.
 *
 * Doris response envelope:
 *   { code: 0, msg: "success", data: { type, time, meta, data: [[...], ...] } }
 *
 * @param stmt      SQL to run
 * @param queryType Short label for metrics tagging (e.g. "point", "aggregate")
 */
export function queryDoris(stmt: string, queryType: string): QueryResult {
  const tag = queryType || 'unknown';
  const res = http.post(
    QUERY_URL,
    JSON.stringify({ stmt }),
    { headers: HEADERS, tags: { query_type: tag } },
  );

  const ok = check(res, {
    'http 200':    r => r.status === 200,
    'doris ok':    r => {
      try { return (r.json() as { code: number }).code === 0; } catch { return false; }
    },
  });

  if (ok) {
    dorisQuerySuccess.add(1, { query_type: tag });
    const body = res.json() as {
      code: number;
      data?: { time?: number; data?: unknown[][] };
    };
    if (body?.data) {
      const timeMs = body.data.time  ?? 0;
      const rows   = body.data.data?.length ?? 0;
      dorisServerQueryTime.add(timeMs, { query_type: tag });
      dorisRowsReturned.add(rows,     { query_type: tag });
      return { ok: true, rows, timeMs, data: body.data.data ?? [] };
    }
  } else {
    dorisQuerySuccess.add(0, { query_type: tag });
    dorisQueryErrors.add(1,  { query_type: tag });
  }

  return { ok: false, rows: 0, timeMs: 0, data: [] };
}

// ---------------------------------------------------------------------------
// Latency measurement helper
// ---------------------------------------------------------------------------

export interface LatencySample {
  /** Number of rows in the sampling window */
  count:  number;
  avgMs:  number;
  maxMs:  number;
  minMs:  number;
}

/**
 * Poll Doris for the end-to-end ingest latency of recently ingested events.
 *
 * Looks at rows whose kafka_produce_ts falls in [NOW-120s, NOW-3s]:
 *   - Older bound (120s): ensures old/stale data is excluded.
 *   - Newer bound (3s):   excludes records still in-flight through Doris's
 *     micro-batch ingest pipeline.
 *
 * Latency is computed using the Doris server clock to avoid client/server skew.
 * Emits the ingestE2eLatency metric for each non-empty sample.
 */
export function measureIngestLatency(): LatencySample {
  const stmt = `
    SELECT
      COUNT(*)                                                            AS cnt,
      AVG(UNIX_TIMESTAMP(NOW(3)) * 1000 - kafka_produce_ts)              AS avg_ms,
      MAX(UNIX_TIMESTAMP(NOW(3)) * 1000 - kafka_produce_ts)              AS max_ms,
      MIN(UNIX_TIMESTAMP(NOW(3)) * 1000 - kafka_produce_ts)              AS min_ms
    FROM ${CONFIG.doris.db}.bench_events
    WHERE kafka_produce_ts BETWEEN
        (UNIX_TIMESTAMP(DATE_SUB(NOW(), INTERVAL 120 SECOND)) * 1000)
      AND
        (UNIX_TIMESTAMP(DATE_SUB(NOW(), INTERVAL 3  SECOND)) * 1000)
  `.trim();

  const result = queryDoris(stmt, 'latency_check');

  if (result.ok && result.data.length > 0) {
    const row   = result.data[0] as (string | null)[];
    const count = parseInt(row[0] ?? '0');
    const avgMs = parseFloat(row[1] ?? '0');
    const maxMs = parseFloat(row[2] ?? '0');
    const minMs = parseFloat(row[3] ?? '0');

    if (count > 0 && avgMs > 0) {
      ingestE2eLatency.add(avgMs);
    }
    return { count, avgMs, maxMs, minMs };
  }

  return { count: 0, avgMs: 0, maxMs: 0, minMs: 0 };
}
