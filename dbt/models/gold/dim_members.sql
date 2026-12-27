{#
  Member HISTORY (SCD Type 2) built from the partner's daily snapshots.
  A new version starts whenever home_country, loyalty_tier or email_verified changes.
  points_balance changes almost daily, so it is NOT versioned (it's a measure, not an attribute).

  Gaps-and-islands: flag rows where an attribute differs from the previous snapshot, then a
  running sum of the flags numbers the versions.

  valid_from of a member's first version is set to 1900-01-01: we assume the first snapshot
  describes the member since signup, so bookings before the partner feed started still find
  a version. valid_to is exclusive; NULL means "current".
#}
with snapshots as (
    select * from {{ ref('silver_member_snapshots') }}
),

flagged as (
    select
        *,
        case
            when lag(home_country)   over (partition by passenger_id order by snapshot_date) is distinct from home_country
              or lag(loyalty_tier)   over (partition by passenger_id order by snapshot_date) is distinct from loyalty_tier
              or lag(email_verified) over (partition by passenger_id order by snapshot_date) is distinct from email_verified
            then 1 else 0
        end as is_change
    from snapshots
),

numbered as (
    select
        *,
        sum(is_change) over (
            partition by passenger_id order by snapshot_date
            rows between unbounded preceding and current row
        ) as version_no
    from flagged
),

versions as (
    select
        passenger_id,
        version_no,
        max(card_id)          as card_id,
        max(home_country)     as home_country,      -- constant within a version
        max(loyalty_tier)     as loyalty_tier,
        bool_or(email_verified) as email_verified,
        min(snapshot_date)    as first_seen,
        max(snapshot_date)    as last_seen
    from numbered
    group by passenger_id, version_no
)

select
    passenger_id,
    version_no,
    card_id,
    home_country,
    loyalty_tier,
    email_verified,
    case when version_no = 1 then date '1900-01-01' else first_seen end    as valid_from,
    lead(first_seen) over (partition by passenger_id order by version_no)    as valid_to,
    first_seen                                                               as first_seen_in_snapshot,
    lead(first_seen) over (partition by passenger_id order by version_no) is null as is_current
from versions
