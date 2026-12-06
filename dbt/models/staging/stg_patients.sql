-- One row per patient. Has private fields (name, SSN, birth date, address).
-- Those columns are masked in Snowflake for analysts (Step 5).
-- Note: Synthea adds numbers to names (e.g. "Corie618") and uses fake SSNs
-- starting with 999. Both are normal for synthetic data.

with source as (

    select * from {{ source('raw', 'patients') }}

),

renamed as (

    select
        id                                  as patient_id,

        -- private fields (PHI)
        first                               as first_name,
        last                                as last_name,
        ssn,
        try_to_date(birthdate)              as birth_date,
        address,
        zip,

        -- not private on their own
        try_to_date(deathdate)              as death_date,
        gender,
        race,
        ethnicity,
        city,
        county,
        state

    from source

)

select * from renamed
