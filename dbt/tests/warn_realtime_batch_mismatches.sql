-- Reconciliation check. Severity WARN: differences are reported, but don't fail the build,
-- because some are expected (e.g. the minute a Flink job was restarted). Read the rows!
{{ config(severity='warn') }}
select *
from {{ ref('recon_airport_minute') }}
where status <> 'match'
