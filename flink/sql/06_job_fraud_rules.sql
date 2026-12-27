-- =============================================================================
-- 06_job_fraud_rules.sql — Step 4 job: enrichment + 3 fraud rules -> fraud-alerts
--
-- Submit (runs in the background on the cluster):
--   docker compose exec jobmanager ./bin/sql-client.sh -i /opt/flink/sql/00_init.sql -f /opt/flink/sql/06_job_fraud_rules.sql
--
-- bookings-clean ──► enrich (passengers, airports) ──┬── Rule 1  velocity          (OVER window)
--                                                     ├── Rule 2  country mismatch  (filter on enriched row)
--                                                     └── Rule 3  card testing      (MATCH_RECOGNIZE)
--                                                                   └──► fraud-alerts (Kafka) ──► redis-writer ──► Redis
-- =============================================================================

SET 'pipeline.name' = 'step4-fraud-rules';

-- The rules read the deduplicated stream from Step 3, so a re-sent message can't
-- count twice toward the velocity rule. Read it from the start of the topic, so the
-- job also checks bookings that arrived before it was submitted.
-- (No state TTL here on purpose: a TTL could expire passenger records from the join state.
--  The rules clean up their own state by event time.)

-- -----------------------------------------------------------------------------
-- Sink: one Kafka topic for all alerts, keyed by card_id
-- -----------------------------------------------------------------------------
CREATE TABLE fraud_alerts_sink (
    alert_id       STRING,          -- unique per alert: rule + triggering booking
    rule           STRING,          -- velocity | country_mismatch | card_testing
    card_id        STRING,
    passenger_id   STRING,
    booking_id     STRING,          -- the booking that triggered the alert
    amount_usd     DOUBLE,
    details        STRING,          -- human-readable explanation
    event_time_ms  BIGINT,          -- event time of the triggering booking
    event_time     STRING,          -- same, readable (your local time)
    detected_at    STRING           -- wall-clock time Flink raised the alert
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'fraud-alerts',
    'properties.bootstrap.servers' = 'kafka:19092',
    'key.format'                   = 'raw',
    'key.fields'                   = 'card_id',
    'value.format'                 = 'json',
    'value.fields-include'         = 'ALL'
);

-- -----------------------------------------------------------------------------
-- Enrichment: event-time TEMPORAL JOIN with the versioned reference tables.
-- "FOR SYSTEM_TIME AS OF b.event_ts" = use the passenger/airport row that was valid
-- when the booking happened. The result keeps event_ts as a time attribute, so the
-- rules below can still use event-time windows and MATCH_RECOGNIZE.
-- -----------------------------------------------------------------------------
CREATE TEMPORARY VIEW bookings_enriched AS
SELECT b.booking_id, b.passenger_id, b.card_id, b.origin, b.destination,
       b.amount_usd, b.ip_country, b.event_time_ms, b.event_ts,
       p.home_country,
       a.country AS origin_country
FROM bookings_clean /*+ OPTIONS('scan.startup.mode' = 'earliest-offset') */ AS b
JOIN passengers FOR SYSTEM_TIME AS OF b.event_ts AS p ON b.passenger_id = p.passenger_id
JOIN airports   FOR SYSTEM_TIME AS OF b.event_ts AS a ON b.origin = a.iata;

EXECUTE STATEMENT SET
BEGIN

-- -----------------------------------------------------------------------------
-- Rule 1 — VELOCITY: 5 or more bookings on the same card within 2 minutes.
-- OVER window: for every booking, count this card's bookings in the 2 minutes up to it.
-- Alert only when the count reaches exactly 5, so one burst gives one alert, not 5+.
-- -----------------------------------------------------------------------------
INSERT INTO fraud_alerts_sink
SELECT CONCAT('velocity-', booking_id), 
       'velocity', 
       card_id, 
       passenger_id, 
       booking_id, 
       amount_usd,
       CONCAT(CAST(cnt_2m AS STRING), ' bookings on this card within 2 minutes'),
       event_time_ms,
       DATE_FORMAT(event_ts, 'yyyy-MM-dd HH:mm:ss'),
       DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd HH:mm:ss')
FROM (
    SELECT *,
           COUNT(*) OVER (
               PARTITION BY card_id
               ORDER BY event_ts
               RANGE BETWEEN INTERVAL '2' MINUTE PRECEDING AND CURRENT ROW
           ) AS cnt_2m
    FROM bookings_enriched
)
WHERE cnt_2m = 5;

-- -----------------------------------------------------------------------------
-- Rule 2 — COUNTRY MISMATCH: booked from a foreign country AND a large amount.
-- Only possible after enrichment: home_country comes from the passengers table.
-- -----------------------------------------------------------------------------
INSERT INTO fraud_alerts_sink
SELECT CONCAT('country_mismatch-', booking_id), 'country_mismatch', card_id, passenger_id, booking_id, amount_usd,
       CONCAT('booked from ', ip_country, ', home country ', home_country,
              ', $', CAST(CAST(amount_usd AS DECIMAL(10, 2)) AS STRING),
              ' (', origin, ' -> ', destination, ')'),
       event_time_ms,
       DATE_FORMAT(event_ts, 'yyyy-MM-dd HH:mm:ss'),
       DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd HH:mm:ss')
FROM bookings_enriched
WHERE ip_country <> home_country
  AND amount_usd > 2000;

-- -----------------------------------------------------------------------------
-- Rule 3 — CARD TESTING (complex event processing with MATCH_RECOGNIZE):
-- a tiny "test" charge (< $10) followed by a large booking (> $1000) on the same card
-- within 5 minutes. MATCH_RECOGNIZE looks for a PATTERN across a card's ordered events.
-- OTHER*? allows any other bookings in between (the * means "zero or more", the ? makes
-- it "as few as possible", so the FIRST large booking completes the match). With a strict
-- (SMALL BIG), one ordinary booking in between would break the pattern.
-- -----------------------------------------------------------------------------
INSERT INTO fraud_alerts_sink
SELECT CONCAT('card_testing-', big_booking_id), 'card_testing', card_id, passenger_id, big_booking_id, big_amount,
       CONCAT('test charge $', CAST(CAST(small_amount AS DECIMAL(10, 2)) AS STRING),
              ' then $', CAST(CAST(big_amount AS DECIMAL(10, 2)) AS STRING),
              ' ', CAST(TIMESTAMPDIFF(SECOND, small_ts, big_ts) AS STRING), ' s later'),
       big_time_ms,
       DATE_FORMAT(big_ts, 'yyyy-MM-dd HH:mm:ss'),
       DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd HH:mm:ss')
FROM bookings_enriched
MATCH_RECOGNIZE (
    PARTITION BY card_id                 -- look at each card's bookings separately
    ORDER BY event_ts                    -- in event-time order
    MEASURES
        BIG.passenger_id    AS passenger_id,
        SMALL.amount_usd    AS small_amount,
        SMALL.event_ts      AS small_ts,
        BIG.booking_id      AS big_booking_id,
        BIG.amount_usd      AS big_amount,
        BIG.event_ts        AS big_ts,
        BIG.event_time_ms   AS big_time_ms
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (SMALL OTHER*? BIG) WITHIN INTERVAL '5' MINUTE
    DEFINE                               -- OTHER is not defined, so it matches any row
        SMALL AS SMALL.amount_usd < 10,
        BIG   AS BIG.amount_usd > 1000
);

END;
