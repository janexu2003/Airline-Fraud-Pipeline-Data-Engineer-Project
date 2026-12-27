-- =============================================================================
-- 03_windows.sql — windowed aggregations (Window Table-Valued Functions)
-- =============================================================================

-- Q7. Bookings and revenue per origin airport, per 1-minute TUMBLING window (event time).
--     Tumbling = fixed, non-overlapping: 10:00–10:01, 10:01–10:02, ...
--     A window's row appears only when the watermark passes window_end,
--     i.e. about 10 s (the watermark delay) after the minute ends.
SELECT window_start, window_end, origin,
       COUNT(*)                   AS bookings,
       ROUND(SUM(amount_usd), 2)  AS revenue_usd
FROM TABLE(
    TUMBLE(TABLE bookings, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, origin;

-- Q8. Same thing with PROCESSING time (proc_ts): windows close by the wall clock.
--     Compare with Q7: late events are counted here (in the minute they ARRIVED),
--     but dropped in Q7. Processing-time results also change if you replay the topic.
SELECT window_start, window_end, origin, COUNT(*) AS bookings
FROM TABLE(
    TUMBLE(TABLE bookings, DESCRIPTOR(proc_ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, origin;

-- Q9. HOPPING (sliding) window: the last 5 minutes, updated every minute.
--     Each event belongs to 5 overlapping windows.
SELECT window_start, window_end, origin, COUNT(*) AS bookings_5m
FROM TABLE(
    HOP(TABLE bookings, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE, INTERVAL '5' MINUTES))
GROUP BY window_start, window_end, origin;

-- Q10. Top 3 airports per 1-minute window (Window Top-N).
SELECT *
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY bookings DESC) AS rn
    FROM (
        SELECT window_start, window_end, origin, COUNT(*) AS bookings
        FROM TABLE(TUMBLE(TABLE bookings, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))
        GROUP BY window_start, window_end, origin
    )
)
WHERE rn <= 3;


--TUMBLE() is a table-valued function (TVF): it takes a table and returns a table.

--FROM TABLE( TUMBLE( TABLE bookings, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE ) )
--            ^function  ^input table  ^which time column      ^window size

--The other window TVFs
--HOP(...): sliding windows;CUMULATE(...): windows that grow;SESSION(...): windows that close after a gap with no activity.
