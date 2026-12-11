-- UAE and Saudi sales: the order lines are nested in "items", so each item becomes one row.
with source as (

    select * from {{ source('raw', 'gulf_orders') }}

),

lines as (

    select
        order_id,
        order_date,
        channel,
        status,
        store_id,
        country_code,
        customer_id,
        unnest(items)                  as item,
        generate_subscripts(items, 1)  as line_no
    from source

),

renamed as (

    select
        order_id,
        line_no,
        cast(order_date as date)                              as order_date,
        channel,
        status,
        item.item_id                                          as item_id,
        cast(item.quantity as integer)                        as quantity,
        cast(item.item_price as double)                       as item_price,
        round(item.quantity * cast(item.item_price as double), 2) as line_total_local,
        store_id,
        country_code,
        customer_id,
        'gulf'                                                as source_system
    from lines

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
