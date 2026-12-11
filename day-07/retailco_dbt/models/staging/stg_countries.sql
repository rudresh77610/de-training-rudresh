-- Country, currency and time zone. The Gulf file lists UAE and Saudi Arabia; India is taken from the India orders.
select
    country_code,
    currency_code,
    timezone
from {{ source('raw', 'gulf_countries') }}

union all

select distinct
    country_code,
    currency_code,
    timezone
from {{ source('raw', 'india_orders') }}
