-- Singular test: every store has exactly one current version in dim_store_history.
-- The snapshot does not enforce this by itself (Day 4 used a unique index for it).
select
    store_id,
    count(*) as current_rows
from {{ ref('dim_store_history') }}
where is_current
group by store_id
having count(*) <> 1
