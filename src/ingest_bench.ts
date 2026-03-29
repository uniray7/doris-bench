/**
 * Ingest Benchmark
 *
 * Two concurrent scenarios:
 *   producer        — K6 VUs produce JSON events to Kafka in batches.
 *   latency_monitor — A single low-rate VU periodically queries Doris to measure
 *                     how long it takes for produced messages to become visible
 *                     (end-to-end Kafka → Doris ingest latency).
 *
 * Key metrics emitted:
 *   kafka_messages_produced   — total messages sent to Kafka
 *   kafka_bytes_produced      — total payload bytes sent to Kafka
 *   ingest_e2e_latency_ms     — avg end-to-end latency per sampling window
 *   doris_query_errors        — errors on latency poll queries
 */

import { Writer } from 'k6/x/kafka';
import { Counter } from 'k6/metrics';
import { Options } from 'k6/options';
import { CONFIG } from './lib/config';
import { generateEvent } from './lib/datagen';
import { measureIngestLatency } from './lib/doris';

// ---------------------------------------------------------------------------
// Module-level state (init context — runs once per VU)
// ---------------------------------------------------------------------------

// One Writer per VU; K6 VU isolation means each VU gets its own instance.
const writer = new Writer({
  brokers:          CONFIG.kafka.brokers,
  topic:            CONFIG.kafka.topic,
  autoCreateTopic:  true,
});

const kafkaMessagesProduced = new Counter('kafka_messages_produced');
const kafkaBytesProduced    = new Counter('kafka_bytes_produced');

// ---------------------------------------------------------------------------
// Test options
// ---------------------------------------------------------------------------

export const options: Options = {
  scenarios: {
    // Ramp up to the configured VU count and hold for the full duration.
    producer: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '30s', target: CONFIG.ingest.vus },
        { duration: CONFIG.ingest.duration, target: CONFIG.ingest.vus },
        { duration: '15s', target: 0 },
      ],
      exec: 'producer',
    },

    // Fires exactly once every 10 seconds.
    // Starts after 30 s so there is data in Doris before the first poll.
    latency_monitor: {
      executor:        'constant-arrival-rate',
      rate:            1,
      timeUnit:        '10s',
      duration:        CONFIG.ingest.duration,
      preAllocatedVUs: 1,
      maxVUs:          2,
      exec:            'latencyMonitor',
      startTime:       '30s',
    },
  },

  thresholds: {
    // p95 end-to-end latency must be under 30 s
    'ingest_e2e_latency_ms': ['p(95)<30000'],
    // Allow at most 10 latency-poll errors before the test fails
    'doris_query_errors':    ['count<10'],
  },
};

// ---------------------------------------------------------------------------
// VU functions
// ---------------------------------------------------------------------------

/**
 * producer — called once per K6 iteration in the "producer" scenario.
 *
 * Produces CONFIG.ingest.batchSize messages per call, tracking both the
 * message count and the raw byte volume for throughput analysis.
 */
export function producer(): void {
  const messages: Array<{ key: string; value: string }> = [];
  let totalBytes = 0;

  for (let i = 0; i < CONFIG.ingest.batchSize; i++) {
    const event = generateEvent(__VU, __ITER, i, CONFIG.ingest.userPoolSize);
    const value = JSON.stringify(event);
    messages.push({ key: event.event_id, value });
    totalBytes += value.length;
  }

  writer.produce({ messages });

  kafkaMessagesProduced.add(CONFIG.ingest.batchSize);
  kafkaBytesProduced.add(totalBytes);
}

/**
 * latencyMonitor — fires every 10 s (controlled by the scenario executor).
 *
 * Queries Doris for the average/max/min end-to-end latency of events produced
 * in the last 2 minutes that are already visible in the bench_events table.
 */
export function latencyMonitor(): void {
  const { count, avgMs, maxMs, minMs } = measureIngestLatency();

  if (count > 0) {
    console.log(
      `[latency] rows_in_window=${count}  avg=${avgMs.toFixed(0)} ms` +
      `  max=${maxMs.toFixed(0)} ms  min=${minMs.toFixed(0)} ms`,
    );
  } else {
    console.log('[latency] no data in sampling window yet — Doris may still be ingesting');
  }
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

export function teardown(): void {
  // Flush and close the writer for clean shutdown.
  writer.close();
}
