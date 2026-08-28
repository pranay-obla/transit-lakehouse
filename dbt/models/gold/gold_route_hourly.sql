{{ config(materialized='table') }}

-- Operational rollup per route and hour: coverage, movement, and the
-- data-quality context needed to read the other two honestly.
--
-- Quality columns sit next to the metrics on purpose. An average speed
-- computed from a route whose feed was 40% stale is a different claim
-- from the same number on a clean route, and separating them into a
-- different table is how that distinction gets lost.

with vp as (
    select * from {{ ref('stg_vehicle_positions') }}
)

select
    route_id,
    max(route_short_name)                       as route_short_name,
    max(route_long_name)                        as route_long_name,
    max(route_type)                             as route_type,
    direction_id,
    service_date,
    event_hour,

    count(*)                                    as pings,
    count(distinct vehicle_id)                  as vehicles,
    count(distinct trip_id)                     as trips,

    -- movement, restricted to usable rows
    round(avg(case when is_usable_for_movement then speed end), 2)          as avg_speed_mps,
    round(approx_percentile(case when is_usable_for_movement
                                 then cast(speed as double) end, 0.5), 2)   as p50_speed_mps,
    round(sum(case when is_usable_for_movement then dist_from_prev_m end)
          / 1000.0, 2)                                                      as distance_km,

    -- quality context for the numbers above
    count_if(is_gps_outlier)                    as gps_outliers,
    round(100.0 * count_if(is_gps_outlier) / nullif(count(*), 0), 3)        as gps_outlier_pct,
    count_if(is_stale)                          as stale_pings,
    round(100.0 * count_if(is_stale) / nullif(count(*), 0), 2)              as stale_pct,
    count_if(not trip_in_schedule)              as pings_off_schedule,
    round(100.0 * count_if(not trip_in_schedule) / nullif(count(*), 0), 2)  as off_schedule_pct,
    round(avg(arrival_lag_seconds), 1)          as avg_arrival_lag_seconds,
    max(dim_feed_version)                       as dim_feed_version

from vp
group by route_id, direction_id, service_date, event_hour
