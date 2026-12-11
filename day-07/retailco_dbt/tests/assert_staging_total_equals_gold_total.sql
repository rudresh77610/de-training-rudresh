-- Singular test: the totals must be the same in every layer, for each country.
--   staging total (local currency)  =  fct_sales total (local currency)   -> no line lost or doubled by the joins
--   fct_sales total (USD)           =  fct_daily_sales total (USD)        -> the daily summary adds up
-- The test returns rows only when something does not match. A difference of up to 1 is allowed (rounding).
with staging as (

    select country_code, sum(line_total_local) as total_local
    from {{ ref('stg_india_orders') }}
    group by country_code

    union all

    select country_code, sum(line_total_local) as total_local
    from {{ ref('stg_gulf_orders') }}
    group by country_code

),

fact as (

    select country_code, sum(line_total_local) as total_local, sum(line_total_usd) as total_usd
    from {{ ref('fct_sales') }}
    group by country_code

),

gold as (

    select country_code, sum(sales_usd) as total_usd
    from {{ ref('fct_daily_sales') }}
    group by country_code

)

select
    coalesce(staging.country_code, fact.country_code, gold.country_code) as country_code,
    staging.total_local as staging_local,
    fact.total_local    as fact_local,
    fact.total_usd      as fact_usd,
    gold.total_usd      as gold_usd
from staging
full outer join fact on staging.country_code = fact.country_code
full outer join gold on coalesce(staging.country_code, fact.country_code) = gold.country_code
where abs(coalesce(staging.total_local, 0) - coalesce(fact.total_local, 0)) > 1
   or abs(coalesce(fact.total_usd, 0) - coalesce(gold.total_usd, 0)) > 1
