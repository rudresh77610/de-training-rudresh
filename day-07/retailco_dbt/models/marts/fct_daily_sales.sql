-- Sales per day, country and channel.
select
    order_date,
    country_code,
    channel,
    count(distinct order_id) as orders,
    count(*)                 as order_lines,
    sum(quantity)            as units,
    sum(line_total_usd)      as sales_usd
from {{ ref('fct_sales') }}
group by order_date, country_code, channel
