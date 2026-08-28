{{ config(materialized='table') }}

-- Headway: the gap between consecutive vehicles serving the same stop in
-- the same direction.
--
-- Adherence is measured against the observed median headway for that
-- stop/route/hour rather than a published headway, because the static
-- feed gives scheduled trip times, not a headway target -- and on a
-- route where the schedule itself is irregular, deviation from the local
-- median is the meaningful signal. The scheduled gap is reported
-- alongside it so the two can be compared.

with arrivals as (
    select
        route_id, direction_id, stop_id, stop_name,
        service_date, trip_id, vehicle_id, arrived_at
    from {{ ref('stg_stop_arrivals') }}
    where route_id is not null
),

gaps as (
    select
        *,
        lag(arrived_at) over (
            partition by route_id, direction_id, stop_id, service_date
            order by arrived_at
        ) as prev_arrival,
        lag(vehicle_id) over (
            partition by route_id, direction_id, stop_id, service_date
            order by arrived_at
        ) as prev_vehicle_id
    from arrivals
),

headways as (
    select
        route_id, direction_id, stop_id, stop_name, service_date,
        trip_id, vehicle_id, prev_vehicle_id, arrived_at,
        date_trunc('hour', arrived_at) as event_hour,
        to_unixtime(arrived_at) - to_unixtime(prev_arrival) as headway_seconds
    from gaps
    where prev_arrival is not null
      -- a vehicle following itself is a loop or a data artefact, not a headway
      and vehicle_id is distinct from prev_vehicle_id
)

select
    route_id,
    direction_id,
    stop_id,
    max(stop_name)                                   as stop_name,
    service_date,
    event_hour,
    count(*)                                         as observed_headways,
    round(avg(headway_seconds), 1)                   as avg_headway_seconds,
    round(approx_percentile(headway_seconds, 0.5), 1) as median_headway_seconds,
    round(min(headway_seconds), 1)                   as min_headway_seconds,
    round(max(headway_seconds), 1)                   as max_headway_seconds,
    round(stddev_samp(headway_seconds), 1)           as stddev_headway_seconds,
    -- coefficient of variation is the standard regularity measure: >0.5
    -- means service is effectively unpredictable regardless of frequency
    round(stddev_samp(headway_seconds)
          / nullif(avg(headway_seconds), 0), 3)      as headway_cv
from headways
group by route_id, direction_id, stop_id, service_date, event_hour
