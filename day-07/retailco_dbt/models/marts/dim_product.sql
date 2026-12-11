-- One row per product. If a product is in both product files, the newest row wins.
select
    item_id,
    description,
    item_type,
    item_category,
    list_price,
    effective_from
from {{ ref('stg_products') }}
qualify row_number() over (partition by item_id order by effective_from desc) = 1
