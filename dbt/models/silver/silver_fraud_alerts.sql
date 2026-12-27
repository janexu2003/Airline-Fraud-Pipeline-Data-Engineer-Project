{#
  One row per alert. When the Step 4 job is resubmitted it re-reads bookings-clean from the
  beginning and raises the same alerts again (same alert_id). Keep the first one detected.
#}
with ranked as (
    select
        *,
        row_number() over (partition by alert_id order by detected_at) as copy_no
    from {{ source('bronze', 'fraud_alerts') }}
    where alert_id is not null
)

select
    alert_id,
    rule,
    card_id,
    passenger_id,
    booking_id,
    amount_usd,
    details,
    event_time_ms,
    cast(from_unixtime(event_time_ms / 1000.0) as timestamp)                   as event_ts,   -- UTC
    -- event_time and detected_at were both formatted by Flink in the same (local) time zone,
    -- so their difference is the detection latency.
    date_diff('second', cast(event_time as timestamp), cast(detected_at as timestamp)) as detection_latency_s
from ranked
where copy_no = 1
