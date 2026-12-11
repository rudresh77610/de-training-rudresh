-- All stores: India and Gulf in one shape.
select
    store_id,
    store_name,
    country_code,
    city_name,
    manager,
    region,
    cast(effective_from as date) as effective_from,
    'india'                      as source_system
from {{ source('raw', 'india_stores') }}

union all

select
    store_id,
    store_name,
    country_code,
    city_name,
    manager,
    region,
    cast(effective_from as date) as effective_from,
    'gulf'                       as source_system
from {{ source('raw', 'gulf_stores') }}
