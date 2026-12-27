-- =============================================================================
-- 07_job_archive_s3.sql — Step 6 job: archive Kafka to the S3 data lake (bronze layer)
--
-- Don't submit this file directly: __LAKE_BUCKET__ must be replaced by your bucket name.
-- Use:   scripts/submit_jobs.sh archive
--
--   bookings      (raw: duplicates + late events included) ──► s3://<bucket>/bronze/bookings/dt=YYYY-MM-DD/hr=HH/
--   fraud-alerts                                          ──► s3://<bucket>/bronze/fraud_alerts/dt=.../hr=.../
--   airport-metrics-1m (every real-time update)           ──► s3://<bucket>/bronze/airport_metrics_1m/dt=.../hr=.../
--                                                             (Step 7b: reconciliation of real-time vs. batch)
--
-- Bronze = an exact, untouched copy of what arrived. Cleaning (dedup, types, joins) happens
-- later in the batch layer (silver, Step 7), so it can always be redone from the raw data.
-- =============================================================================

SET 'pipeline.name' = 'step6-archive-to-s3';

-- Archiving is light work: one parallel task is plenty, uses only 1 slot, and writes
-- 1 file per hour-folder per roll instead of 3 (fewer small files in S3).
SET 'parallelism.default' = '1';

-- Partitions (dt, hr) are computed in UTC: a data lake should not depend on anyone's time zone.
SET 'table.local-time-zone' = 'UTC';

-- -----------------------------------------------------------------------------
-- Sinks: the FILESYSTEM connector, pointed at S3 (s3a:// = Flink's S3 plugin).
-- PARTITIONED BY creates the folders dt=.../hr=... . Glue's partition projection
-- (Terraform) knows this layout, so Athena can query new folders immediately.
-- -----------------------------------------------------------------------------
CREATE TABLE bronze_bookings_s3 (
    booking_id      STRING,
    passenger_id    STRING,
    card_id         STRING,
    origin          STRING,
    destination     STRING,
    amount_usd      DOUBLE,
    ip_country      STRING,
    event_time_ms   BIGINT,
    kafka_partition INT,       -- where the message came from: lineage, and the tie-breaker
    kafka_offset    BIGINT,    -- for deduplication in the silver layer
    kafka_ts        STRING,    -- when the producer sent it (UTC)
    dt              STRING,
    hr              STRING
) PARTITIONED BY (dt, hr) WITH (
    'connector' = 'filesystem',
    'path'      = 's3a://__LAKE_BUCKET__/bronze/bookings',
    'format'    = 'json',
    -- A file is closed ("rolled") after 2 minutes or 64 MB, then made visible at the next
    -- checkpoint. Shorter = fresher data in S3, but more small files (slower queries).
    'sink.rolling-policy.rollover-interval' = '2 min',
    'sink.rolling-policy.check-interval'    = '30 s',
    'sink.rolling-policy.file-size'         = '64MB',
    -- Write an empty _SUCCESS file into a partition once it is complete (a common signal
    -- for batch jobs that the hour is ready).
    'sink.partition-commit.trigger'     = 'process-time',
    'sink.partition-commit.delay'       = '1 h',
    'sink.partition-commit.policy.kind' = 'success-file'
);

CREATE TABLE bronze_airport_metrics_s3 (
    minute_ms        BIGINT,
    origin           STRING,
    minute_label     STRING,
    bookings         BIGINT,
    revenue_usd      DOUBLE,
    kafka_partition  INT,
    kafka_offset     BIGINT,     -- newest offset per (minute_ms, origin) = the final real-time value
    kafka_ts         STRING,
    dt               STRING,
    hr               STRING
) PARTITIONED BY (dt, hr) WITH (
    'connector' = 'filesystem',
    'path'      = 's3a://__LAKE_BUCKET__/bronze/airport_metrics_1m',
    'format'    = 'json',
    'sink.rolling-policy.rollover-interval' = '2 min',
    'sink.rolling-policy.check-interval'    = '30 s',
    'sink.partition-commit.trigger'     = 'process-time',
    'sink.partition-commit.delay'       = '1 h',
    'sink.partition-commit.policy.kind' = 'success-file'
);

CREATE TABLE bronze_fraud_alerts_s3 (
    alert_id       STRING,
    rule           STRING,
    card_id        STRING,
    passenger_id   STRING,
    booking_id     STRING,
    amount_usd     DOUBLE,
    details        STRING,
    event_time_ms  BIGINT,
    event_time     STRING,
    detected_at    STRING,
    dt             STRING,
    hr             STRING
) PARTITIONED BY (dt, hr) WITH (
    'connector' = 'filesystem',
    'path'      = 's3a://__LAKE_BUCKET__/bronze/fraud_alerts',
    'format'    = 'json',
    'sink.rolling-policy.rollover-interval' = '2 min',
    'sink.rolling-policy.check-interval'    = '30 s',
    'sink.partition-commit.trigger'     = 'process-time',
    'sink.partition-commit.delay'       = '1 h',
    'sink.partition-commit.policy.kind' = 'success-file'
);

-- Read from where this job's consumer group left off; on its very first run, from the
-- beginning of the topic (so everything Kafka still has gets archived once).
EXECUTE STATEMENT SET
BEGIN

INSERT INTO bronze_bookings_s3
SELECT booking_id, passenger_id, card_id, origin, destination, amount_usd, ip_country, event_time_ms,
       kafka_partition, kafka_offset,
       DATE_FORMAT(kafka_ts, 'yyyy-MM-dd HH:mm:ss.SSS'),
       DATE_FORMAT(TO_TIMESTAMP_LTZ(event_time_ms, 3), 'yyyy-MM-dd'),
       DATE_FORMAT(TO_TIMESTAMP_LTZ(event_time_ms, 3), 'HH')
FROM bookings /*+ OPTIONS('scan.startup.mode' = 'group-offsets',
                          'properties.group.id' = 'flink-archive-bookings',
                          'properties.auto.offset.reset' = 'earliest') */;

INSERT INTO bronze_fraud_alerts_s3
SELECT alert_id, rule, card_id, passenger_id, booking_id, amount_usd, details,
       event_time_ms, event_time, detected_at,
       DATE_FORMAT(TO_TIMESTAMP_LTZ(event_time_ms, 3), 'yyyy-MM-dd'),
       DATE_FORMAT(TO_TIMESTAMP_LTZ(event_time_ms, 3), 'HH')
FROM fraud_alerts /*+ OPTIONS('scan.startup.mode' = 'group-offsets',
                              'properties.group.id' = 'flink-archive-alerts',
                              'properties.auto.offset.reset' = 'earliest') */;

INSERT INTO bronze_airport_metrics_s3
SELECT minute_ms, origin, minute_label, bookings, revenue_usd,
       kafka_partition, kafka_offset,
       DATE_FORMAT(kafka_ts, 'yyyy-MM-dd HH:mm:ss.SSS'),
       DATE_FORMAT(TO_TIMESTAMP_LTZ(minute_ms, 3), 'yyyy-MM-dd'),
       DATE_FORMAT(TO_TIMESTAMP_LTZ(minute_ms, 3), 'HH')
FROM airport_metrics_changelog /*+ OPTIONS('scan.startup.mode' = 'group-offsets',
                                           'properties.group.id' = 'flink-archive-metrics',
                                           'properties.auto.offset.reset' = 'earliest') */
WHERE minute_ms IS NOT NULL;

END;
