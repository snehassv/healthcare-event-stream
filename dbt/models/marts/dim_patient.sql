-- Patient dimension: one row per patient.
-- Private columns (first_name, last_name, ssn, birth_date, address, zip) are
-- masked by Snowflake masking policies. The post-hook attaches them after
-- every build (see macros/apply_phi_masking.sql).

{{ config(post_hook="{{ apply_phi_masking(this) }}") }}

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
