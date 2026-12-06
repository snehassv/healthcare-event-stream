-- Patient dimension: one row per patient.
-- Private columns (first_name, last_name, ssn, birth_date, address, zip)
-- get Snowflake masking policies in Step 5, so analysts can't see them.

select
    patient_id,
    first_name,
    last_name,
    ssn,
    birth_date,
    address,
    zip,
    gender,
    race,
    ethnicity,
    city,
    county,
    state,
    death_date,
    death_date is not null      as is_deceased
from {{ ref('stg_patients') }}
