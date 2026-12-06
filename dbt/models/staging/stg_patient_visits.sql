-- One row per Kafka message from topic patient-visits.
-- Staging only cleans: names, types, and Kafka metadata.
-- Duplicates are still here on purpose. They are removed in the intermediate layer.
-- All timestamps are UTC, stored without a timezone (timestamp_ntz).

with source as (

    select * from {{ source('raw', 'patient_visits') }}

),

renamed as (

    select
        -- ids
        event_id,
        encounter_id,
        patient_id,
        provider_id,
        organization_id,
        payer_id,

        -- event
        event_type,
        convert_timezone('UTC', try_to_timestamp_tz(event_time))::timestamp_ntz   as event_time,

        -- visit
        convert_timezone('UTC', try_to_timestamp_tz(visit_start))::timestamp_ntz  as visit_start,
        convert_timezone('UTC', try_to_timestamp_tz(visit_end))::timestamp_ntz    as visit_end,
        encounter_class,
        code                                                                       as encounter_code,
        description                                                                as encounter_description,
        reason_code,
        reason_description,

        -- money
        try_to_number(base_cost, 12, 2)                                            as base_cost,
        try_to_number(total_claim_cost, 12, 2)                                     as total_claim_cost,
        try_to_number(payer_coverage, 12, 2)                                       as payer_coverage,

        -- kafka metadata (field names inside the VARIANT are case-sensitive)
        record_metadata:"partition"::number                                        as kafka_partition,
        record_metadata:"offset"::number                                           as kafka_offset,
        -- CreateTime = when the message arrived in Kafka, in epoch milliseconds (the 3)
        to_timestamp_ntz(record_metadata:"CreateTime"::number, 3)                  as arrived_at

    from source

)

select * from renamed
