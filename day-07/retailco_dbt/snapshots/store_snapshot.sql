{% snapshot store_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='store_id',
        strategy='timestamp',
        updated_at='updated_at'
    )
}}

-- SCD Type 2 for stores. Each run compares the stores with the last snapshot:
-- a store whose effective_from is newer gets a new version, and the old version is closed.
select
    store_id,
    store_name,
    country_code,
    city_name,
    manager,
    region,
    effective_from,
    cast(effective_from as timestamp) as updated_at
from {{ ref('stg_stores') }}

{% endsnapshot %}
