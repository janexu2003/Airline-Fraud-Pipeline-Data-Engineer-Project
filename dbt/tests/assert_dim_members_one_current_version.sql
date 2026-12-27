-- Every member must have exactly one current version. Returns the members that don't (test fails if any).
select passenger_id, sum(case when is_current then 1 else 0 end) as current_versions
from {{ ref('dim_members') }}
group by passenger_id
having sum(case when is_current then 1 else 0 end) <> 1
