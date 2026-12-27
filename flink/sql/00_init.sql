-- =============================================================================
-- 00_init.sql — loaded when the SQL client starts (sql-client.sh -i ...)
-- Defines the Kafka source table used by every query in Step 2.
-- =============================================================================

-- Show results as a scrolling table in the terminal (instead of a full-screen view).
SET 'sql-client.execution.result-mode' = 'tableau';

-- Show TIMESTAMP_LTZ values (event_ts, kafka_ts, window bounds) in your local time.
SET 'table.local-time-zone' = 'America/Los_Angeles';

CREATE TABLE IF NOT EXISTS bookings (
    -- Fields from the JSON message value. Names must match the JSON keys.
    booking_id     STRING,
    passenger_id   STRING,
    card_id        STRING,
    origin         STRING,
    destination    STRING,
    amount_usd     DOUBLE,
    ip_country     STRING,
    event_time_ms  BIGINT,          -- when the booking happened (epoch milliseconds)

    -- Computed column: event time as a proper timestamp.
    event_ts AS TO_TIMESTAMP_LTZ(event_time_ms, 3),

    -- Metadata columns: read from the Kafka record itself, not from the JSON.
    kafka_partition INT              METADATA FROM 'partition' VIRTUAL,
    kafka_offset    BIGINT           METADATA FROM 'offset'    VIRTUAL,
    kafka_ts        TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,  -- when the producer sent it

    -- Processing time: the wall-clock time when Flink handles the row.
    -- is a processing-time attribute.
    proc_ts AS PROCTIME(), 

    -- Watermark: "I have probably seen every event up to (max event_ts - 10 s)".
    -- Windows on event_ts close once the watermark passes their end.
    -- Events older than the watermark when they arrive are LATE.
    WATERMARK FOR event_ts AS event_ts - INTERVAL '10' SECOND
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'bookings',
    'properties.bootstrap.servers' = 'kafka:19092',   -- the in-Docker listener
    'properties.group.id'          = 'flink-step2',
    'scan.startup.mode'            = 'latest-offset', -- only new events (override per query, see 01)
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'true'           -- skip malformed messages instead of failing
);

-- -----------------------------------------------------------------------------
-- Step 3+: the DEDUPLICATED stream, written by 05_job_dedup_and_metrics.sql.
-- Same columns as `bookings`; each booking_id appears once.
-- Used to check the dedup job, and as the input for the fraud rules in Step 4.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bookings_clean (
    booking_id     STRING,
    passenger_id   STRING,
    card_id        STRING,
    origin         STRING,
    destination    STRING,
    amount_usd     DOUBLE,
    ip_country     STRING,
    event_time_ms  BIGINT,
    event_ts AS TO_TIMESTAMP_LTZ(event_time_ms, 3),
    proc_ts  AS PROCTIME(),
    WATERMARK FOR event_ts AS event_ts - INTERVAL '10' SECOND
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'bookings-clean',
    'properties.bootstrap.servers' = 'kafka:19092',
    'properties.group.id'          = 'flink-bookings-clean',
    'scan.startup.mode'            = 'latest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'true'
);

-- -----------------------------------------------------------------------------
-- Step 4+: reference data for enrichment (files mounted from data/reference/).
-- They are VERSIONED tables (primary key + time attribute), so a stream can join them
-- "as of" each booking's event time: an event-time temporal join.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS passengers (
    passenger_id  STRING,
    name          STRING,
    home_country  STRING,
    home_airport  STRING,
    card_id       STRING,
    signup_date   DATE,
    -- Version time: this passenger record is valid from the signup date on.
    valid_from AS CAST(CAST(signup_date AS TIMESTAMP(3)) AS TIMESTAMP_LTZ(3)),
    WATERMARK FOR valid_from AS valid_from,
    PRIMARY KEY (passenger_id) NOT ENFORCED
) WITH (
    'connector' = 'filesystem',
    'path'      = '/opt/flink/data/reference/passengers.jsonl',
    'format'    = 'json'
);

CREATE TABLE IF NOT EXISTS airports (
    iata     STRING,
    name     STRING,
    city     STRING,
    country  STRING,
    lat      DOUBLE,
    lon      DOUBLE,
    -- Airports don't change: one version, valid since 1970.
    valid_from AS TO_TIMESTAMP_LTZ(0, 3),
    WATERMARK FOR valid_from AS valid_from,
    PRIMARY KEY (iata) NOT ENFORCED
) WITH (
    'connector' = 'filesystem',
    'path'      = '/opt/flink/data/reference/airports.jsonl',
    'format'    = 'json'
);

-- -----------------------------------------------------------------------------
-- Step 6+: the alerts written by the Step 4 job, as a source (for archiving to S3).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fraud_alerts (
    alert_id       STRING,
    rule           STRING,
    card_id        STRING,
    passenger_id   STRING,
    booking_id     STRING,
    amount_usd     DOUBLE,
    details        STRING,
    event_time_ms  BIGINT,
    event_time     STRING,
    detected_at    STRING
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'fraud-alerts',
    'properties.bootstrap.servers' = 'kafka:19092',
    'properties.group.id'          = 'flink-fraud-alerts',
    'scan.startup.mode'            = 'latest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'true'
);

-- -----------------------------------------------------------------------------
-- Step 7b+: the UPSERT topic airport-metrics-1m read as a plain stream of messages
-- (every update, not just the latest value), to archive the real-time numbers to S3.
-- The batch layer then keeps the newest message per key: the upsert rule, applied in SQL.
-- Tombstones (empty messages) are skipped by the JSON format.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS airport_metrics_changelog (
    minute_ms        BIGINT,
    origin           STRING,
    minute_label     STRING,
    bookings         BIGINT,
    revenue_usd      DOUBLE,
    kafka_partition  INT              METADATA FROM 'partition' VIRTUAL,
    kafka_offset     BIGINT           METADATA FROM 'offset'    VIRTUAL,
    kafka_ts         TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'airport-metrics-1m',
    'properties.bootstrap.servers' = 'kafka:19092',
    'properties.group.id'          = 'flink-airport-metrics-changelog',
    'scan.startup.mode'            = 'latest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'true'
);



--WATERMARK FOR ... AS ... is a declaration in the table definition
--It isn't a function you call. It's a clause in CREATE TABLE, in the same family as PRIMARY KEY

--A table can have at most one WATERMARK declaration, so one event-time column per table.


--The important idea is that a Flink table stores no data itself. It's a definition that points at an external system. 
--The columns describe what the data looks like; the WITH options describe where it lives and how to read it.
--WITH ('connector' = 'filesystem', 'path' = 's3://bucket/bronze/bookings/', 'format' = 'parquet')  -- files on S3
--WITH ('connector' = 'print')                                                                      -- print to logs (your Step 2 job's sink)
--WITH ('connector' = 'jdbc', 'url' = 'jdbc:postgresql://...', 'table-name' = 'bookings')           -- a database table