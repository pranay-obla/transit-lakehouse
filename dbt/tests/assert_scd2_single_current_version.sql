-- Exactly one open version per key. Two current rows means the close-out
-- step of the SCD2 merge did not run.
{% set dims = [
    ('dim_routes', 'route_id'),
    ('dim_stops',  'stop_id'),
    ('dim_trips',  'trip_id')
] %}

{% for dim, key in dims %}
select '{{ dim }}' as dimension, {{ key }} as entity_id, count(*) as current_versions
from {{ source('silver', dim) }}
where is_current
group by {{ key }}
having count(*) > 1
{% if not loop.last %}union all{% endif %}
{% endfor %}
