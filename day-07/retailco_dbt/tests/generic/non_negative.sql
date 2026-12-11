{#
  Custom generic test: an amount must not be negative (>= 0).
  It returns the rows that break the rule, and the test fails if there are any.
  Use it in a schema file:   data_tests: [non_negative]
#}
{% test non_negative(model, column_name) %}

select {{ column_name }}
from {{ model }}
where {{ column_name }} < 0

{% endtest %}
