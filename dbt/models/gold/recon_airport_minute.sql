{#
  RECONCILIATION: real-time vs. batch, per minute and airport.
    batch     = recomputed here from the complete, deduplicated bronze data (the truth)
    real-time = the final value the Step 3 Flink job published (silver_airport_metrics_realtime)

  Only minutes the real-time job covered are compared, and the newest 3 minutes are skipped
  (they may still be changing). Expected reasons for differences:
    * Flink job (re)started mid-minute: its state starts empty, so that minute is undercounted
    * a booking arrived later than the Flink state TTL (1 h): counted as a fresh minute
#}
with batch as (
    select
        event_time_ms - mod(event_time_ms, 60000)  as minute_ms,
        origin,
        count(*)                                   as batch_bookings,
        round(sum(amount_usd), 2)                  as batch_revenue_usd
    from {{ ref('silver_bookings') }}
    group by 1, 2
),

realtime as (
    select * from {{ ref('silver_airport_metrics_realtime') }}
),

covered as (
    select min(minute_ms) as first_minute, max(minute_ms) - 180000 as last_minute
    from realtime
),

joined as (
    select
        coalesce(b.minute_ms, r.minute_ms)   as minute_ms,
        coalesce(b.origin, r.origin)         as origin,
        b.batch_bookings,
        r.realtime_bookings,
        b.batch_revenue_usd,
        r.realtime_revenue_usd
    from batch b
    full outer join realtime r
        on b.minute_ms = r.minute_ms and b.origin = r.origin
)

select
    cast(from_unixtime(j.minute_ms / 1000) as timestamp)                   as minute_utc,
    j.minute_ms,
    j.origin,
    j.batch_bookings,
    j.realtime_bookings,
    coalesce(j.batch_bookings, 0) - coalesce(j.realtime_bookings, 0)        as diff_bookings,
    j.batch_revenue_usd,
    j.realtime_revenue_usd,
    case
        when j.realtime_bookings is null              then 'missing_in_realtime'
        when j.batch_bookings is null                 then 'missing_in_batch'
        when j.batch_bookings = j.realtime_bookings   then 'match'
        else 'mismatch'
    end                                                                     as status
from joined j
cross join covered c
where j.minute_ms between c.first_minute and c.last_minute
