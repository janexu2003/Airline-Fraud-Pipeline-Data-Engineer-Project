{#
  The partner's daily member snapshots, typed and deduplicated: if the partner re-uploads a
  day, keep one row per member and day (from the newest file name).
#}
with ranked as (
    select
        *,
        row_number() over (partition by passenger_id, dt order by "$path" desc) as rn
    from {{ source('landing', 'passengers') }}
    where passenger_id is not null
)

select
    passenger_id,
    card_id,
    upper(loyalty_tier)                       as loyalty_tier,
    cast(points_balance as bigint)            as points_balance,
    home_country,
    cast(email_verified as boolean)           as email_verified,
    cast(profile_updated_at as date)          as profile_updated_at,
    cast(dt as date)                          as snapshot_date
from ranked
where rn = 1
