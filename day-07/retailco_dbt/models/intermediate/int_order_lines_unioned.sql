{{ config(materialized='ephemeral') }}

-- India and Gulf order lines in one table, same columns.
select * from {{ ref('stg_india_orders') }}

union all by name

select * from {{ ref('stg_gulf_orders') }}
