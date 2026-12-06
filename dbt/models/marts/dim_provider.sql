-- Provider dimension: one row per provider, with the organization they work for.
-- (We join the organization here, so analysts need only one join.)

select
    p.provider_id,
    p.provider_name,
    p.provider_gender,
    p.specialty,
    p.organization_id,
    o.organization_name,
    o.city                  as organization_city,
    o.state                 as organization_state
from {{ ref('stg_providers') }} as p
left join {{ ref('stg_organizations') }} as o
    on p.organization_id = o.organization_id
