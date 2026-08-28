{% test accepted_range(model, column_name, min_value, max_value) %}
-- Local rather than dbt_utils: one macro is cheaper than a package
-- dependency and a `dbt deps` network fetch for a reviewer running this
-- for the first time.
select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null
  and ({{ column_name }} < {{ min_value }} or {{ column_name }} > {{ max_value }})
{% endtest %}
