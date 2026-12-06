-- Audit list: events that arrived after the late window.
-- They are NOT counted in fct_visits or fct_daily_visits. We keep them here
-- instead of dropping them silently, so someone can review them
-- (for example, to find which clinic's system was offline).

select
    event_id,
    encounter_id,
    patient_id,
    organization_id,
    encounter_class,
    visit_date,
    event_time,
    arrived_at,
    round(lateness_minutes / 60, 1)        as lateness_hours,
    total_claim_cost
from {{ ref('int_patient_visits') }}
where arrival_status = 'too_late'
