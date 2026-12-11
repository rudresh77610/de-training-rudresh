{#
  Loads the raw files as is into the DuckDB schema "raw" (one table per file).
  Every CSV column stays text; the staging models fix the types.
  Run it once, and again whenever the files change:
      dbt run-operation load_raw
#}
{% macro load_raw() %}
  {% set dir = var('raw_data_dir') %}

  {% set files = {
    'india_orders':         "read_csv('" ~ dir ~ "/india_all_data.csv', header=true, all_varchar=true)",
    'india_stores':         "read_csv('" ~ dir ~ "/india_store.csv', header=true, all_varchar=true)",
    'india_products':       "read_csv('" ~ dir ~ "/india_product.csv', header=true, all_varchar=true)",
    'india_exchange_rates': "read_csv('" ~ dir ~ "/india_exchange_rate.csv', header=true, all_varchar=true)",
    'gulf_orders':          "read_json('" ~ dir ~ "/order.jsonl', format='newline_delimited')",
    'gulf_customers':       "read_json('" ~ dir ~ "/customer.jsonl', format='newline_delimited')",
    'gulf_stores':          "read_json('" ~ dir ~ "/store.jsonl', format='newline_delimited')",
    'gulf_products':        "read_json('" ~ dir ~ "/product.jsonl', format='newline_delimited')",
    'gulf_countries':       "read_json('" ~ dir ~ "/country.jsonl', format='newline_delimited')",
    'gulf_exchange_rates':  "read_json('" ~ dir ~ "/exchange_rate.jsonl', format='newline_delimited')"
  } %}

  {% do run_query('create schema if not exists raw') %}

  {% for name, reader in files.items() %}
    {% do run_query('create or replace table raw.' ~ name ~ ' as select * from ' ~ reader) %}
    {% do log('loaded raw.' ~ name, info=true) %}
  {% endfor %}
{% endmacro %}
