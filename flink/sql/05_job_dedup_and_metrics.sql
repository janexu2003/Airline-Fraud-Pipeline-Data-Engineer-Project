
-- A topic is just storage, a log of messages. 
-- Programs read from topics (consumers) and write to topics (producers).
-- Here the Flink job sits in the middle: it consumes bookings and produces the two new topics.

-- =============================================================================
-- 05_job_dedup_and_metrics.sql — Step 3 job: deduplicate + live airport metrics
--
-- Submit (runs in the background on the cluster):
--   docker compose exec jobmanager ./bin/sql-client.sh -i /opt/flink/sql/00_init.sql -f /opt/flink/sql/05_job_dedup_and_metrics.sql
--
--                      ┌──► bookings-clean      (Kafka, append)  each booking once
-- bookings ──► dedup ──┤
--                      └──► airport-metrics-1m  (Kafka, upsert)  bookings + revenue per airport per minute
--                                                     └──► redis-writer (Python) ──► Redis
-- =============================================================================

SET 'pipeline.name' = 'step3-dedup-and-metrics';

-- Keep state only as long as needed. Without a TTL, the dedup state (one entry per
-- booking_id) and the per-minute counters would grow forever.
--   * duplicates arrive within ~5 s of the original
--   * late events arrive up to ~10 min late
-- 1 hour covers both with margin.
SET 'table.exec.state.ttl' = '1 h';

-- Mini-batch: buffer input for up to 2 s and update each counter once per batch,
-- instead of once per event. Far fewer updates are sent to Kafka and Redis.
SET 'table.exec.mini-batch.enabled'      = 'true';
SET 'table.exec.mini-batch.allow-latency' = '2 s';
SET 'table.exec.mini-batch.size'          = '1000';

-- -----------------------------------------------------------------------------
-- Sink 1: deduplicated bookings (append-only Kafka topic)
-- -----------------------------------------------------------------------------
CREATE TABLE bookings_clean_sink (
    booking_id     STRING,
    passenger_id   STRING,
    card_id        STRING,
    origin         STRING,
    destination    STRING,
    amount_usd     DOUBLE,
    ip_country     STRING,
    event_time_ms  BIGINT
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'bookings-clean',
    'properties.bootstrap.servers' = 'kafka:19092',
    'key.format'                   = 'raw',          -- message key = card_id, same as the input topic
    'key.fields'                   = 'card_id',
    'value.format'                 = 'json',
    'value.fields-include'         = 'ALL'
);

-- -----------------------------------------------------------------------------
-- Sink 2: per-minute airport metrics (UPSERT Kafka topic)
-- The primary key (minute_ms, origin) becomes the Kafka message key. Every update to a
-- (minute, airport) pair is a new message with the same key; the newest value wins.
-- -----------------------------------------------------------------------------
CREATE TABLE airport_metrics_1m (
    minute_ms     BIGINT,          -- start of the minute, epoch ms (event time)
    origin        STRING,
    minute_label  STRING,          -- e.g. '2026-12-19 20:47' (your local time), for humans
    bookings      BIGINT,
    revenue_usd   DOUBLE,
    PRIMARY KEY (minute_ms, origin) NOT ENFORCED
) WITH (
    'connector'                    = 'upsert-kafka',
    'topic'                        = 'airport-metrics-1m',
    'properties.bootstrap.servers' = 'kafka:19092',
    'key.format'                   = 'json',
    'value.format'                 = 'json'
);

-- -----------------------------------------------------------------------------
-- Deduplication: keep the FIRST message per booking_id.
-- ROW_NUMBER() ... WHERE rn = 1 is the standard Flink SQL dedup pattern. Ordered by
-- processing time + "keep first", Flink emits each booking once and never retracts it,
-- so the result is still append-only (it can go to a plain Kafka topic).
-- -----------------------------------------------------------------------------
CREATE TEMPORARY VIEW bookings_dedup AS
SELECT booking_id, passenger_id, card_id, origin, destination, amount_usd, ip_country, event_time_ms
FROM (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY booking_id ORDER BY proc_ts ASC) AS rn
    FROM bookings
)
WHERE rn = 1;

-- -----------------------------------------------------------------------------
-- Both INSERTs run as ONE job (statement set): the Kafka source and the dedup state
-- are shared instead of being computed twice.
-- -----------------------------------------------------------------------------
EXECUTE STATEMENT SET
BEGIN

INSERT INTO bookings_clean_sink
SELECT * FROM bookings_dedup;

-- An UPDATING aggregation (not a window): there is no "window closed", so a late
-- event simply updates the count of the minute it belongs to. Redis gets the
-- corrected number a moment later. (Compare: the TUMBLE window in Step 2 dropped it.)
INSERT INTO airport_metrics_1m
SELECT
    event_time_ms - MOD(event_time_ms, 60000)                                     AS minute_ms,
    origin,
    DATE_FORMAT(TO_TIMESTAMP_LTZ(event_time_ms - MOD(event_time_ms, 60000), 3),
                'yyyy-MM-dd HH:mm')                                                AS minute_label,
    COUNT(*)                                                                       AS bookings,
    ROUND(SUM(amount_usd), 2)                                                      AS revenue_usd
FROM bookings_dedup
GROUP BY event_time_ms - MOD(event_time_ms, 60000), origin;

END;
