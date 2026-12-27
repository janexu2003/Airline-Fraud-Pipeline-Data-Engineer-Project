-- =============================================================================
-- 02_event_time.sql — event time vs. arrival time, watermarks and late events
-- =============================================================================

-- Q4. How late did each event arrive?
--     event_ts = when the booking happened; kafka_ts = when the producer sent it.
--     Most rows show ~0 s. The injected late events show 30–600 s.
SELECT card_id, event_ts, kafka_ts,
       TIMESTAMPDIFF(SECOND, event_ts, kafka_ts) AS arrival_delay_s
FROM bookings
WHERE TIMESTAMPDIFF(SECOND, event_ts, kafka_ts) > 5;

-- Q5. The current watermark next to each event.
--     CURRENT_WATERMARK(event_ts) is NULL until the first watermark is generated.
SELECT card_id, event_ts, CURRENT_WATERMARK(event_ts) AS current_wm
FROM bookings;

-- Q6. LATE events: they arrive after the watermark has already moved past their event time.
--     A window drops such an event only if the event's window has ALREADY fired
--     (watermark >= window_end). A slightly late event whose window is still open
--     is still counted. With 30 s - 10 min of lateness, most of these miss their window.
SELECT card_id, event_ts, CURRENT_WATERMARK(event_ts) AS current_wm, amount_usd
FROM bookings
WHERE event_ts < CURRENT_WATERMARK(event_ts);


--partition 0 ──► source 任务 0 ──► 水位线 0(只根据分区 0 的数据计算)
--partition 1 ──► source 任务 1 ──► 水位线 1(只根据分区 1 的数据计算)
--partition 2 ──► source 任务 2 ──► 水位线 2(只根据分区 2 的数据计算)
--每个任务只看自己分区的数据，计算"自己读到的最大 event_ts − 10 秒"，完全不知道其他分区进行到哪里了。所以刚才 card-0244 所在的任务会落后 5 分钟，而其他任务早已到了 11:31。