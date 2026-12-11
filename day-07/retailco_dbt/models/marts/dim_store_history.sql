-- Store history (SCD Type 2): one row per store version, built from the snapshot.
select
    dbt_scd_id                                        as store_version_id,
    store_id,
    store_name,
    country_code,
    city_name,
    manager,
    region,
    dbt_valid_from                                    as valid_from,
    coalesce(dbt_valid_to, timestamp '9999-12-31')    as valid_to,
    dbt_valid_to is null                              as is_current
from {{ ref('store_snapshot') }}
