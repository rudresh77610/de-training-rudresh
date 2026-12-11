-- All customers. Gulf customers have their own file; India customers sit inside the India order file.
select
    customer_id,
    customer_name,
    email,
    phone,
    country_code,
    city_name,
    cast(signup_date as date) as signup_date,
    'gulf'                    as source_system
from {{ source('raw', 'gulf_customers') }}

union all

select distinct on (customer_id)
    customer_id,
    customer_name,
    email,
    phone,
    customer_country_code     as country_code,
    customer_city             as city_name,
    cast(signup_date as date) as signup_date,
    'india'                   as source_system
from {{ source('raw', 'india_orders') }}
