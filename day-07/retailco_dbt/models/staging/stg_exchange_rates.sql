-- Daily USD rate per currency unit: India (INR) and Gulf (AED, SAR).
select
    cast(rate_date as date)       as rate_date,
    currency_code,
    cast(usd_per_unit as double)  as usd_per_unit
from {{ source('raw', 'india_exchange_rates') }}

union all

select
    cast(rate_date as date)       as rate_date,
    currency_code,
    cast(usd_per_unit as double)  as usd_per_unit
from {{ source('raw', 'gulf_exchange_rates') }}
