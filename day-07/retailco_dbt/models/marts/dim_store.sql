-- One row per store.
select
    stores.store_id,
    stores.store_name,
    stores.country_code,
    countries.country_name,
    stores.city_name,
    stores.manager,
    stores.region,
    stores.effective_from
from {{ ref('stg_stores') }} as stores
left join (
    select distinct country_code, country_name from {{ ref('country_map') }}
) as countries
    on stores.country_code = countries.country_code
