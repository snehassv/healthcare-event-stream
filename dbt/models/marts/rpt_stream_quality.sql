-- One row that sums up what the pipeline found in the stream.
-- These are the numbers for the README. They should match what the producer
-- reported it injected (data/producer_summary.json).

with messages as (

    select count(*) as messages_received
    from {{ ref('stg_patient_visits') }}

),

events as (

    select
        count(*)                                     as unique_events,
        sum(copies_received - 1)                     as duplicates_removed,
        count_if(arrival_status = 'on_time')         as on_time_events,
        count_if(arrival_status = 'late_accepted')   as late_accepted_events,
        count_if(arrival_status = 'too_late')        as too_late_events,
        round(max(lateness_minutes) / 60, 1)         as max_lateness_hours
    from {{ ref('int_patient_visits') }}

)

select
    messages.messages_received,
    events.*,
    {{ var('late_window_hours') }}                   as late_window_hours
from messages
cross join events
