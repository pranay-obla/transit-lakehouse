-- valid_to before valid_from is a version that was never valid.
{% set dims = ['dim_routes', 'dim_stops', 'dim_trips'] %}

{% for dim in dims %}
select '{{ dim }}' as dimension, valid_from, valid_to
from {{ source('silver', dim) }}
where valid_to is not null and valid_to < valid_from
{% if not loop.last %}union all{% endif %}
{% endfor %}
