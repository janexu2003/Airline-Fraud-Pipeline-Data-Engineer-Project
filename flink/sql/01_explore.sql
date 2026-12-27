-- =============================================================================
-- 01_explore.sql — look at the stream (run each query on its own, Ctrl+C... see guide)
-- =============================================================================

-- Q1. Raw events with their Kafka partition and offset.
--     Same card_id -> always the same partition (the message key decides it).
SELECT kafka_partition, kafka_offset, card_id, origin, destination, amount_usd, event_ts FROM bookings;

-- Q2. Read from the beginning of the topic instead of only new events.
--     /*+ OPTIONS(...) */ is a "dynamic table option": overrides the table's WITH options for one query.
SELECT kafka_partition, kafka_offset, card_id, amount_usd, event_ts FROM bookings OPTIONS('scan.startup.mode' = 'earliest-offset');

-- Q3. Filtering and projections work like normal SQL, but the query never ends:
--     it keeps emitting rows as new events arrive.
SELECT card_id, origin, destination, amount_usd, ip_country
FROM bookings
WHERE amount_usd > 1500;

-- Override connector options for one query (what you just used)
FROM bookings /*+ OPTIONS('scan.startup.mode' = 'earliest-offset') */

-- Tell the planner how to do a join (relevant in Step 4's enrichment)
--SELECT /*+ BROADCAST(airports) */ ...
--SELECT /*+ LOOKUP('table'='passengers', 'retry-predicate'='lookup_miss', ...) */ ...