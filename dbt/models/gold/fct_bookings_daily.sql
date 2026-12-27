{#
  Bookings and revenue per day, origin airport and loyalty tier.
  The tier is the one valid ON THE BOOKING DATE (point-in-time join with dim_members),
  not today's tier - otherwise an upgrade would rewrite history.
#}
select
    cast(b.event_ts as date)                        as booking_date,
    b.origin,
    coalesce(m.loyalty_tier, 'NON_MEMBER')          as loyalty_tier,
    count(*)                                        as bookings,
    round(sum(b.amount_usd), 2)                     as revenue_usd,
    round(avg(b.amount_usd), 2)                     as avg_amount_usd
from {{ ref('silver_bookings') }} b
left join {{ ref('dim_members') }} m
    on  b.passenger_id = m.passenger_id
    and cast(b.event_ts as date) >= m.valid_from
    and (m.valid_to is null or cast(b.event_ts as date) < m.valid_to)
group by 1, 2, 3
