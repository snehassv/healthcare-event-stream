-- Visit fact: one row per visit that counts in reports.
-- Duplicates were removed in int_patient_visits.
-- too_late events are NOT here (see rpt_too_late_events), because they arrived
-- after the late window, when daily reports are treated as final.

select
    -- keys
    event_id,
    encounter_id,
    patient_id,
    provider_id,
    organization_id,
    payer_id,

    -- when
    visit_date,
    visit_start,
    visit_end,
    datediff('minute', visit_start, visit_end)        as visit_duration_minutes,

    -- what
    encounter_class,
    encounter_code,
    encounter_description,
    reason_code,
    reason_description,

    -- money
    total_claim_cost,
    payer_coverage,
    total_claim_cost - payer_coverage                  as patient_cost,

    -- data quality (useful to explain a number that changed)
    arrival_status,
    lateness_minutes,
    arrived_at

from {{ ref('int_patient_visits') }}
where arrival_status in ('on_time', 'late_accepted')
