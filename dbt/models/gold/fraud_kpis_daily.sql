{# Per day and rule: how many alerts, how many cards, how much money flagged, relative to all bookings. #}
with alerts as (
    select
        cast(event_ts as date)        as alert_date,
        rule,
        count(*)                      as alerts,
        count(distinct card_id)       as cards_flagged,
        sum(amount_usd)               as flagged_amount_usd,
        approx_percentile(detection_latency_s, 0.5) as median_detection_latency_s
    from {{ ref('silver_fraud_alerts') }}
    group by 1, 2
),

bookings as (
    select
        cast(event_ts as date)        as booking_date,
        count(*)                      as bookings,
        sum(amount_usd)               as revenue_usd
    from {{ ref('silver_bookings') }}
    group by 1
)

select
    a.alert_date,
    a.rule,
    a.alerts,
    a.cards_flagged,
    round(a.flagged_amount_usd, 2)                                  as flagged_amount_usd,
    b.bookings                                                      as total_bookings,
    round(1000.0 * a.alerts / nullif(b.bookings, 0), 2)              as alerts_per_1000_bookings,
    round(100.0 * a.flagged_amount_usd / nullif(b.revenue_usd, 0), 3) as pct_of_revenue_flagged,
    a.median_detection_latency_s
from alerts a
left join bookings b on a.alert_date = b.booking_date
