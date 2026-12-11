{{ config(
    materialized='incremental',
    unique_key='sale_id',
    incremental_strategy='delete+insert',
    on_schema_change='fail'
) }}

-- One row per order line. The column types are fixed by the contract in _marts.yml.
select
    order_id || '-' || cast(line_no as varchar) as sale_id,
    order_id,
    cast(line_no as integer)           as line_no,
    cast(order_date as date)           as order_date,
    store_id,
    item_id,
    customer_id,
    country_code,
    channel,
    channel_group,
    status,
    cast(quantity as integer)          as quantity,
    cast(item_price as double)         as item_price,
    cast(line_total_local as double)   as line_total_local,
    currency_code,
    cast(usd_per_unit as double)       as usd_per_unit,
    cast(line_total_usd as double)     as line_total_usd,
    cast({{ to_usd('item_price', 'usd_per_unit') }} as double) as item_price_usd,
    source_system
from {{ ref('int_order_lines_usd') }}

{% if is_incremental() %}
-- Late rows: look back a few days before the newest date already loaded.
-- Rows in that window are deleted by sale_id and inserted again, so late rows are added and corrected rows are replaced.
where order_date >= (select max(order_date) from {{ this }}) - interval {{ var('lookback_days') }} day
{% endif %}
