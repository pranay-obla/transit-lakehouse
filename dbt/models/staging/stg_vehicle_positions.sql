{{ config(materialized='view') }}

-- Single place where the "which rows count as usable" decision is made.
-- Gold models select from here rather than re-deriving the filter, so the
-- definition cannot drift between metrics.
--
-- Outliers are excluded from movement metrics but NOT hidden: the flag
-- and reason survive into this view so any model can count what was
-- excluded, and gold_data_quality reports it explicitly.

with source as (
    select * from {{ source('silver', 'vehicle_positions') }}
)

select
    vehicle_id,
    event_timestamp,
    service_date,
    date_trunc('hour', event_timestamp)     as event_hour,

    trip_id,
    route_id,
    direction_id,
    route_short_name,
    route_long_name,
    route_type,
    stop_id,
    stop_name,
    current_stop_sequence,
    current_status,
    schedule_relationship,

    latitude,
    longitude,
    speed,
    bearing,
    dist_from_prev_m,
    secs_from_prev,
    implied_speed_mps,

    occupancy_status,
    occupancy_percentage,

    trip_in_schedule,
    is_gps_outlier,
    gps_outlier_reason,
    is_outside_service_area,
    is_stale,
    staleness_seconds,
    dim_feed_version,

    ingest_ts,
    -- how long the event took to reach us; drives the late-arrival stats
    to_unixtime(ingest_ts) - to_unixtime(event_timestamp) as arrival_lag_seconds,

    {% if var('exclude_gps_outliers') %}
    not is_gps_outlier                       as is_usable_for_movement
    {% else %}
    true                                     as is_usable_for_movement
    {% endif %}

from source
