-- Example staging model. Use it as the pattern for your own staging models.
-- A staging model does only 3 things:
--   1. picks the columns we need
--   2. gives them clear names
--   3. changes text into the right types
-- No joins and no business rules here. Those come later.

with source as (

    select * from {{ source('raw', 'organizations') }}

),

renamed as (

    select
        id                          as organization_id,
        name                        as organization_name,
        city,
        state,
        zip,
        try_to_double(lat)          as latitude,    -- try_ returns NULL instead of failing on bad text
        try_to_double(lon)          as longitude,
        try_to_number(utilization)  as utilization
    from source

)

select * from renamed
