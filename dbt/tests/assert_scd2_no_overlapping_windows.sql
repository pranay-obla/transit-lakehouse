-- A Type 2 dimension is wrong the moment two versions of the same key
-- claim the same day. Every row returned here is a corrupted history.
{% set dims = [
    ('dim_routes', 'route_id'),
    ('dim_stops',  'stop_id'),
    ('dim_trips',  'trip_id')
] %}

{% for dim, key in dims %}
select
    '{{ dim }}' as dimension,
    a.{{ key }} as entity_id,
    a.valid_from as a_from, a.valid_to as a_to,
    b.valid_from as b_from, b.valid_to as b_to
from {{ source('silver', dim) }} a
join {{ source('silver', dim) }} b
  on  a.{{ key }} = b.{{ key }}
 and a.valid_from < b.valid_from
 and coalesce(a.valid_to, date '9999-12-31') >= b.valid_from
{% if not loop.last %}union all{% endif %}
{% endfor %}
