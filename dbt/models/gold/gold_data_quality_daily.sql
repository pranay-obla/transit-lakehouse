{{ config(materialized='table') }}

-- Daily data-quality scorecard. This is the table that answers "can I
-- trust yesterday's numbers?" without opening a Spark log.

with vp as (
    select * from {{ ref('stg_vehicle_positions') }}
),

late as (
    select
        cast(event_timestamp as date) as service_date,
        count(*)                     as late_events,
        round(avg(lateness_seconds), 1) as avg_lateness_seconds,
        max(lateness_seconds)        as max_lateness_seconds
    from {{ source('silver', 'late_events') }}
    group by cast(event_timestamp as date)
)

select
    v.service_date,
    count(*)                                                     as total_events,
    count(distinct v.vehicle_id)                                 as vehicles,
    count(distinct v.route_id)                                   as routes,

    count_if(v.is_gps_outlier)                                   as gps_outliers,
    round(100.0 * count_if(v.is_gps_outlier) / nullif(count(*), 0), 3)      as gps_outlier_pct,
    count_if(v.is_outside_service_area)                          as outside_service_area,
    count_if(v.is_stale)                                         as stale_events,
    round(100.0 * count_if(v.is_stale) / nullif(count(*), 0), 2)            as stale_pct,
    count_if(not v.trip_in_schedule)                             as events_off_schedule,
    round(100.0 * count_if(not v.trip_in_schedule) / nullif(count(*), 0), 2) as off_schedule_pct,
    count_if(v.trip_id is null)                                  as null_trip_id,
    round(100.0 * count_if(v.trip_id is null) / nullif(count(*), 0), 3)     as null_trip_id_pct,

    round(avg(v.arrival_lag_seconds), 1)                         as avg_arrival_lag_seconds,
    round(approx_percentile(cast(v.arrival_lag_seconds as double), 0.95), 1) as p95_arrival_lag_seconds,

    coalesce(l.late_events, 0)                                   as late_events,
    round(100.0 * coalesce(l.late_events, 0) / nullif(count(*), 0), 3)      as late_event_pct,
    l.max_lateness_seconds
from vp v
left join late l on v.service_date = l.service_date
group by v.service_date, l.late_events, l.max_lateness_seconds
