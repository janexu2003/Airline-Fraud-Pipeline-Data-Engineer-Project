{#
  One row per booking. Bronze has every message as received: ~5% are re-sent duplicates
  (same booking_id, later Kafka offset). Keep the FIRST copy that reached Kafka - the same
  "keep first" rule as the Flink dedup in Step 3, but here over the complete history.
#}
{{ config(partitioned_by=['dt']) }}

with ranked as (
    select
        *,
        row_number() over (
            partition by booking_id
            order by kafka_ts, kafka_partition, kafka_offset
        ) as copy_no,
        count(*) over (partition by booking_id) as copies_received
    from {{ source('bronze', 'bookings') }}
    where booking_id is not null
)

select
    booking_id,
    passenger_id,
    card_id,
    origin,
    destination,
    amount_usd,
    ip_country,
    event_time_ms,
    cast(from_unixtime(event_time_ms / 1000.0) as timestamp)              as event_ts,      -- UTC
    cast(kafka_ts as timestamp)                                           as received_ts,   -- UTC
    date_diff('second',
              cast(from_unixtime(event_time_ms / 1000.0) as timestamp),
              cast(kafka_ts as timestamp))                                as arrival_delay_s,
    copies_received - 1                                                   as duplicates_dropped,
    dt                                                                    -- partition column must be last
from ranked
where copy_no = 1
