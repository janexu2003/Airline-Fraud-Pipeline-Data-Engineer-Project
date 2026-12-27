-- A member's versions must not overlap in time: each version ends where the next one starts.
select a.passenger_id, a.version_no, b.version_no as overlapping_version
from {{ ref('dim_members') }} a
join {{ ref('dim_members') }} b
  on  a.passenger_id = b.passenger_id
  and a.version_no < b.version_no
  and (a.valid_to is null or a.valid_to > b.valid_from)
