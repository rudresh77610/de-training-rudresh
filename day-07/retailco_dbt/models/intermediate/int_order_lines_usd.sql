-- Adds the currency, the exchange rate of the order date, and the line total in USD.
select
    lines.*,
    countries.currency_code,
    rates.usd_per_unit,
    {{ to_usd('lines.line_total_local', 'rates.usd_per_unit') }} as line_total_usd
from {{ ref('int_order_lines_unioned') }} as lines
left join {{ ref('stg_countries') }} as countries
    on lines.country_code = countries.country_code
left join {{ ref('stg_exchange_rates') }} as rates
    on rates.rate_date = lines.order_date
    and rates.currency_code = countries.currency_code
