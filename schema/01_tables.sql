-- Doris table schema for doris-bench
-- Run via scripts/setup.sh or: mysql -h <fe_host> -P 9030 -u root < schema/01_tables.sql

CREATE DATABASE IF NOT EXISTS bench_db;

USE bench_db;

-- ---------------------------------------------------------------------------
-- bench_events
-- Main fact table. Populated by Kafka Routine Load during the ingest benchmark.
--
-- DUPLICATE KEY model is chosen for append-only event data: no deduplication
-- overhead, maximum ingest throughput.
--
-- kafka_produce_ts (BIGINT epoch ms) is the basis for end-to-end latency
-- calculation: latency ≈ UNIX_TIMESTAMP(ingest_ts)*1000 - kafka_produce_ts
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bench_db.bench_events (
    event_id          VARCHAR(64)    NOT NULL   COMMENT 'Unique event identifier (VU-ITER-SEQ)',
    user_id           INT            NOT NULL   COMMENT 'Foreign key to bench_users',
    event_type        VARCHAR(32)    NOT NULL   COMMENT 'view | click | search | add_to_cart | purchase | refund',
    category          VARCHAR(32)    NOT NULL   COMMENT 'Product category',
    amount            DECIMAL(12, 2) NOT NULL   DEFAULT '0.00',
    region            VARCHAR(32)    NOT NULL   COMMENT 'Geographic region',
    ts                DATETIME       NOT NULL   COMMENT 'Event wall-clock time',
    kafka_produce_ts  BIGINT         NOT NULL   COMMENT 'Unix epoch ms when the message was produced to Kafka',
    ingest_ts         DATETIME(3)    NOT NULL   DEFAULT CURRENT_TIMESTAMP COMMENT 'Timestamp set by Doris on ingest — used for latency measurement'
)
DUPLICATE KEY(event_id, user_id)
PARTITION BY RANGE(ts) ()
DISTRIBUTED BY HASH(event_id) BUCKETS 16
PROPERTIES (
    "replication_num"               = "1",
    -- Dynamic daily partitions: keeps 3 days of history, creates 2 days ahead.
    "dynamic_partition.enable"      = "true",
    "dynamic_partition.time_unit"   = "DAY",
    "dynamic_partition.start"       = "-3",
    "dynamic_partition.end"         = "2",
    "dynamic_partition.prefix"      = "p",
    "dynamic_partition.buckets"     = "16"
);

-- ---------------------------------------------------------------------------
-- bench_users
-- Dimension table. Pre-seeded once by scripts/setup.sh.
-- UNIQUE KEY model for efficient point lookups in join queries.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bench_db.bench_users (
    user_id     INT         NOT NULL   COMMENT 'Primary key',
    username    VARCHAR(64) NOT NULL,
    age         TINYINT     NOT NULL,
    country     VARCHAR(8)  NOT NULL   COMMENT 'ISO country code, e.g. US, JP',
    tier        VARCHAR(16) NOT NULL   COMMENT 'bronze | silver | gold | platinum',
    created_at  DATETIME    NOT NULL   DEFAULT '2024-01-01 00:00:00'
)
UNIQUE KEY(user_id)
DISTRIBUTED BY HASH(user_id) BUCKETS 8
PROPERTIES (
    "replication_num" = "1"
);
