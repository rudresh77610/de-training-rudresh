-- All products: India and Gulf in one shape.
select
    item_id,
    description,
    item_type,
    item_category,
    cast(list_price as double)   as list_price,
    cast(effective_from as date) as effective_from,
    'india'                      as source_system
from {{ source('raw', 'india_products') }}

union all

select
    item_id,
    description,
    item_type,
    item_category,
    cast(list_price as double)   as list_price,
    cast(effective_from as date) as effective_from,
    'gulf'                       as source_system
from {{ source('raw', 'gulf_products') }}
