-- A visit event can't arrive in Kafka before the visit ended.
-- If this happens, a clock or timezone is wrong somewhere
-- (for example, a local time read as UTC).
-- A dbt test fails if this query returns any rows.

select
    event_id,
    event_time,
    arrived_at,
    lateness_minutes
from {{ ref('int_patient_visits') }}
where lateness_minutes < 0
