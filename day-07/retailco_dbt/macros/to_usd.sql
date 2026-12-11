{#
  Currency conversion in one place: amount in local currency x rate = amount in USD, rounded.
    to_usd('line_total_local', 'usd_per_unit')       ->  round(line_total_local * usd_per_unit, 2)
  If the rate is missing (null), the result is null.
  Used in: int_order_lines_usd and fct_sales.
#}
{% macro to_usd(amount_column, rate_column, decimals=2) %}
    round({{ amount_column }} * {{ rate_column }}, {{ decimals }})
{% endmacro %}
