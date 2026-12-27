{#
  The FINAL real-time value of each (minute, airport) counter, as the Step 3 Flink job last
  published it. Bronze holds every update (1 -> 5 -> 14 -> 15); the newest Kafka offset per
  key is the current value. This is the upsert rule, applied in SQL.
  All updates for one key are in the same Kafka partition (same message key), so ordering by
  offset within the key is correct.
#}
with ranked as (
    select
        *,
        row_number() over (partition by minute_ms, origin order by kafka_offset desc) as rn,
        count(*) over (partition by minute_ms, origin)                              as updates_received
    from {{ source('bronze', 'airport_metrics_1m') }}
    where minute_ms is not null
)

select
    minute_ms,
    origin,
    bookings      as realtime_bookings,
    revenue_usd   as realtime_revenue_usd,
    updates_received
from ranked
where rn = 1
