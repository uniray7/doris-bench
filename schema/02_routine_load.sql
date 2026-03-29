-- Routine Load job: continuously consumes bench_events from Kafka into Doris.
--
-- Placeholders ${KAFKA_BROKERS} and ${KAFKA_TOPIC} are substituted by
-- scripts/setup.sh using envsubst before this SQL is executed.
--
-- The ingest_ts column is NOT listed in COLUMNS so Doris assigns it the
-- DEFAULT CURRENT_TIMESTAMP value at ingest time — enabling latency measurement.

CREATE ROUTINE LOAD bench_db.bench_events_load ON bench_events
COLUMNS(event_id, user_id, event_type, category, amount, region, ts, kafka_produce_ts)
PROPERTIES (
    "format"             = "json",
    "jsonpaths"          = "[\"$.event_id\",\"$.user_id\",\"$.event_type\",\"$.category\",\"$.amount\",\"$.region\",\"$.ts\",\"$.kafka_produce_ts\"]",
    -- Micro-batch interval (seconds). Lower = fresher data, higher CPU on FE/BE.
    "max_batch_interval" = "5",
    "max_batch_rows"     = "1000000",
    -- 200 MB per batch
    "max_batch_size"     = "209715200",
    "strict_mode"        = "false"
)
FROM KAFKA (
    "kafka_broker_list"              = "${KAFKA_BROKERS}",
    "kafka_topic"                    = "${KAFKA_TOPIC}",
    "property.group.id"              = "doris-bench-routine-load",
    "property.kafka_default_offsets" = "OFFSET_BEGINNING"
);

-- ---------------------------------------------------------------------------
-- Operational reference (run manually as needed)
-- ---------------------------------------------------------------------------

-- Check job status:
-- SHOW ROUTINE LOAD FOR bench_db.bench_events_load\G

-- Pause ingestion:
-- PAUSE ROUTINE LOAD FOR bench_db.bench_events_load;

-- Resume ingestion:
-- RESUME ROUTINE LOAD FOR bench_db.bench_events_load;

-- Stop and remove the job:
-- STOP ROUTINE LOAD FOR bench_db.bench_events_load;
