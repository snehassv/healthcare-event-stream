-- One row per visit event: duplicates removed, and every event labeled
-- with how late it arrived.
--
-- Step 1, dedup: Kafka delivers "at least once", so the same event can
--   arrive more than once (same event_id). We keep the FIRST copy that arrived.
-- Step 2, lateness: lateness = arrived_at - event_time.
--   on_time        arrived within the grace period (normal network delay)
--   late_accepted  arrived late, but inside the late window -> still counted in daily reports
--   too_late       arrived after the late window -> kept for audit, not counted
-- The two limits are dbt vars in dbt_project.yml, so the rule is written down in one place.

with visits as (

    select * from {{ ref('stg_patient_visits') }}

),

deduplicated as (

    select
        *,
        -- How many copies of this event arrived (1 = no duplicate)
        count(*) over (partition by event_id) as copies_received
    from visits
    -- Keep the first copy that arrived. Partition and offset break ties,
    -- so the result is the same on every run.
    qualify row_number() over (
        partition by event_id
        order by arrived_at, kafka_partition, kafka_offset
    ) = 1

),

with_lateness as (

    select
        *,
        -- Snowflake can't subtract timestamps with "-", so we use datediff
        datediff('second', event_time, arrived_at) / 60.0 as lateness_minutes
    from deduplicated

)

select
    *,
    case
        when lateness_minutes <= {{ var('on_time_grace_minutes') }}  then 'on_time'
        when lateness_minutes <= {{ var('late_window_hours') }} * 60 then 'late_accepted'
        else 'too_late'
    end                                                    as arrival_status,
    event_time::date                                       as visit_date
from with_lateness
