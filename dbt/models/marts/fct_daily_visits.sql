-- Daily visits: one row per day, organization and visit type.
-- Built from fct_visits, so duplicates and too-late events are already left out.

select
    md5(concat_ws('|', visit_date, organization_id, encounter_class))   as daily_visit_key,
    visit_date,
    organization_id,
    encounter_class,

    count(*)                                        as visit_count,
    count(distinct patient_id)                      as unique_patients,
    count_if(arrival_status = 'late_accepted')      as late_accepted_visits,

    sum(total_claim_cost)                           as total_claim_cost,
    sum(payer_coverage)                             as total_payer_coverage,
    sum(patient_cost)                               as total_patient_cost

from {{ ref('fct_visits') }}
group by visit_date, organization_id, encounter_class
