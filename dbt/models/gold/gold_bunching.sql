{{ config(materialized='table') }}

-- Bunching: two vehicles arriving at the same stop far closer together
-- than the local norm, the visible symptom of a route falling apart.
--
-- Threshold is relative, not absolute. A 3-minute gap is bunching on a
-- 20-minute route and normal on the Red Line, so each headway is
-- compared to the median for its own stop/route/hour.

with headways as (
    select
        h.route_id, h.direction_id, h.stop_id, h.service_date,
        h.trip_id, h.vehicle_id, h.prev_vehicle_id, h.arrived_at,
        date_trunc('hour', h.arrived_at) as event_hour,
        h.headway_seconds
    from (
        select
            route_id, direction_id, stop_id, service_date,
            trip_id, vehicle_id, arrived_at,
            lag(vehicle_id) over (partition by route_id, direction_id, stop_id, service_date
                                  order by arrived_at) as prev_vehicle_id,
            to_unixtime(arrived_at) - to_unixtime(
                lag(arrived_at) over (partition by route_id, direction_id, stop_id, service_date
                                      order by arrived_at)) as headway_seconds
        from {{ ref('stg_stop_arrivals') }}
        where route_id is not null
    ) h
    where h.headway_seconds is not null
      and h.vehicle_id is distinct from h.prev_vehicle_id
),

with_median as (
    select
        h.*,
        b.median_headway_seconds
    from headways h
    join {{ ref('gold_headway_adherence') }} b
      on  h.route_id     = b.route_id
      and h.stop_id      = b.stop_id
      and h.service_date = b.service_date
      and h.event_hour   = b.event_hour
      and h.direction_id is not distinct from b.direction_id
)

select
    route_id,
    direction_id,
    stop_id,
    service_date,
    event_hour,
    vehicle_id,
    prev_vehicle_id,
    trip_id,
    arrived_at,
    round(headway_seconds, 1)                       as headway_seconds,
    median_headway_seconds,
    round(headway_seconds
          / nullif(median_headway_seconds, 0), 3)   as headway_ratio,
    headway_seconds
      < {{ var('bunching_ratio') }} * median_headway_seconds  as is_bunched
from with_median
where median_headway_seconds > 0
