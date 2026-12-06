-- Reconciliation test: the daily table must add up to the visit fact.
-- If a join or group-by bug drops or doubles rows, the totals won't match.
-- The test fails if this query returns a row.

with daily as (
    select sum(visit_count) as visits, sum(total_claim_cost) as cost
    from {{ ref('fct_daily_visits') }}
),

visits as (
    select count(*) as visits, sum(total_claim_cost) as cost
    from {{ ref('fct_visits') }}
)

select
    daily.visits  as daily_visits,
    visits.visits as fact_visits,
    daily.cost    as daily_cost,
    visits.cost   as fact_cost
from daily
cross join visits
where daily.visits <> visits.visits
   or daily.cost   <> visits.cost
