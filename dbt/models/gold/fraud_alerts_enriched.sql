{#
  Each alert with the member's profile AS OF the alert, and whether the profile changed
  shortly before - a classic account-takeover signal (attacker changes the country or email,
  then books). Combines the real-time alerts (Kafka -> Flink) with the partner's batch file.
#}
select
    a.alert_id,
    a.rule,
    a.card_id,
    a.passenger_id,
    a.amount_usd,
    a.details,
    a.event_ts,
    m.loyalty_tier,
    m.home_country                                                       as member_home_country,
    m.version_no                                                         as profile_version,
    case when m.version_no > 1
         then date_diff('day', m.valid_from, cast(a.event_ts as date)) end as days_since_profile_change,
    coalesce(m.version_no > 1
             and date_diff('day', m.valid_from, cast(a.event_ts as date)) <= 7, false) as recent_profile_change
from {{ ref('silver_fraud_alerts') }} a
left join {{ ref('dim_members') }} m
    on  a.passenger_id = m.passenger_id
    and cast(a.event_ts as date) >= m.valid_from
    and (m.valid_to is null or cast(a.event_ts as date) < m.valid_to)
