-- One row per customer.
select
    customer_id,
    customer_name,
    email,
    phone,
    country_code,
    city_name,
    signup_date
from {{ ref('stg_customers') }}
qualify row_number() over (partition by customer_id order by signup_date desc) = 1
