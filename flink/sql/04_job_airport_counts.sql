-- =============================================================================
-- 04_job_airport_counts.sql — a long-running JOB (not an interactive query)
--
-- Submit it in the background with:
--   docker compose exec jobmanager ./bin/sql-client.sh -i /opt/flink/sql/00_init.sql -f /opt/flink/sql/04_job_airport_counts.sql
-- Then watch the output:
--   docker compose logs -f taskmanager
-- The job keeps running after the SQL client exits. Stop it in the Flink UI (Cancel Job).
--
-- In Step 3 this 'print' sink is replaced by Redis.
-- =============================================================================

SET 'pipeline.name' = 'step2-airport-counts-1m';

CREATE TABLE IF NOT EXISTS airport_counts_print (
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3),
    origin       STRING,
    bookings     BIGINT,
    revenue_usd  DOUBLE
) WITH (
    'connector'        = 'print',
    'print-identifier' = 'airport-1m'   -- prefix on each printed line
);

INSERT INTO airport_counts_print
SELECT window_start, window_end, origin,
       COUNT(*),
       ROUND(SUM(amount_usd), 2)
FROM TABLE(
    TUMBLE(TABLE bookings, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, origin;
