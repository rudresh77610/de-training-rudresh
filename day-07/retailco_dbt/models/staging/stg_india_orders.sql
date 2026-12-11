-- India sales: one row per order line. Fix names and types, and map country and channel with the seeds.
with source as (

    select * from {{ source('raw', 'india_orders') }}

),

renamed as (

    select
        order_id,
        cast(line_no as integer)         as line_no,
        cast(order_date as date)         as order_date,
        channel,
        status,
        item_id,
        cast(quantity as integer)        as quantity,
        cast(item_price as double)       as item_price,
        cast(line_total_local as double) as line_total_local,
        store_id,
        country_code,
        customer_id,
        'india'                          as source_system
    from source

)

select
    renamed.order_id,
    renamed.line_no,
    renamed.order_date,
    channel_map.channel,
    channel_map.channel_group,
    renamed.status,
    renamed.item_id,
    renamed.quantity,
    renamed.item_price,
    renamed.line_total_local,
    renamed.store_id,
    country_map.country_code,
    renamed.customer_id,
    renamed.source_system
from renamed
left join {{ ref('channel_map') }} as channel_map
    on lower(renamed.channel) = channel_map.channel
left join {{ ref('country_map') }} as country_map
    on upper(renamed.country_code) = country_map.country_alias
