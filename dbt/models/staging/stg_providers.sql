-- One row per provider (clinician).

with source as (

    select * from {{ source('raw', 'providers') }}

),

renamed as (

    select
        id                  as provider_id,
        organization        as organization_id,
        name                as provider_name,
        gender              as provider_gender,
        speciality          as specialty,      -- Synthea spells it "speciality"
        city,
        state
    from source

)

select * from renamed
