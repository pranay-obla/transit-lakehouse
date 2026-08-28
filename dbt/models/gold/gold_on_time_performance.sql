{{ config(materialized='table') }}

-- On-time performance by route and hour.
--
-- Real OTP, not a proxy: observed arrivals are matched against the
-- scheduled timetable from the static feed release that was in force on
-- the trip's own service date. Joining to today's timetable would
-- silently re-baseline every historical number every time the agency
-- republishes.
--
-- Turning a scheduled time into an instant is where this model is
-- easiest to get silently wrong, in two ways:
--
--   1. GTFS times are LOCAL clock times. Treating them as UTC produced
--      0% on-time across every route with a ~14,700s mean "delay" --
--      which is just Boston's UTC-4 offset wearing a trenchcoat. The
--      timezone comes from agency.txt via gtfs_feed_versions, not from
--      a hardcoded literal.
--   2. Times may exceed 24:00:00 for trips running past midnight. The
--      GTFS spec defines them relative to noon-minus-12h of the service
--      day precisely so this stays correct across DST transitions, so
--      that is how it is computed here rather than adding to midnight.

with arrivals as (
    select * from {{ ref('stg_stop_arrivals') }}
),

-- The schedule release covering each arrival's service date.
--
-- Restricted to the releases whose validity window actually overlaps the
-- observed data before the join. schedule_stop_times holds 6.7M rows
-- across three releases; joining all of them and filtering afterwards
-- is what pushed Trino into task abandonment on this box.
observed_dates as (
    select min(service_date) as min_sd, max(service_date) as max_sd
    from arrivals
),

schedule as (
    select
        s.trip_id,
        s.stop_id,
        s.stop_sequence,
        s.arrival_seconds,
        s.valid_from,
        s.valid_to,
        s.feed_version
    from {{ source('silver', 'schedule_stop_times') }} s
    cross join observed_dates d
    where s.valid_from <= d.max_sd
      and coalesce(s.valid_to, date '9999-12-31') >= d.min_sd
),

agency_tz as (
    select coalesce(max(agency_timezone), '{{ var("fallback_agency_timezone") }}') as tz
    from {{ source('silver', 'gtfs_feed_versions') }}
),

matched as (
    select
        a.route_id,
        a.direction_id,
        a.service_date,
        a.trip_id,
        a.stop_id,
        a.arrived_at,
        sch.feed_version                                  as schedule_feed_version,
        -- local noon, minus 12h, plus the GTFS offset -> a real instant
        at_timezone(
            date_add('second', sch.arrival_seconds - 43200,
                with_timezone(date_add('hour', 12, cast(a.service_date as timestamp)), tz.tz)),
            'UTC')                                        as scheduled_arrival,
        to_unixtime(a.arrived_at) - to_unixtime(
            at_timezone(
                date_add('second', sch.arrival_seconds - 43200,
                    with_timezone(date_add('hour', 12, cast(a.service_date as timestamp)), tz.tz)),
                'UTC'))                                   as delay_seconds
    from arrivals a
    cross join agency_tz tz
    join schedule sch
      on  a.trip_id  = sch.trip_id
      and a.stop_id  = sch.stop_id
      and a.service_date >= sch.valid_from
      and a.service_date <= coalesce(sch.valid_to, date '9999-12-31')
)

select
    route_id,
    direction_id,
    service_date,
    date_trunc('hour', arrived_at)                          as event_hour,
    count(*)                                                as observed_arrivals,
    count(distinct trip_id)                                 as trips,

    count_if(delay_seconds between {{ var('on_time_early_seconds') }}
                                and {{ var('on_time_late_seconds') }})  as on_time,
    count_if(delay_seconds <  {{ var('on_time_early_seconds') }})        as early,
    count_if(delay_seconds >  {{ var('on_time_late_seconds') }})         as late,

    round(100.0 * count_if(delay_seconds between {{ var('on_time_early_seconds') }}
                                             and {{ var('on_time_late_seconds') }})
          / nullif(count(*), 0), 2)                         as on_time_pct,

    round(avg(delay_seconds), 1)                            as avg_delay_seconds,
    round(approx_percentile(delay_seconds, 0.5), 1)         as p50_delay_seconds,
    round(approx_percentile(delay_seconds, 0.9), 1)         as p90_delay_seconds,
    max(delay_seconds)                                      as max_delay_seconds,
    max(schedule_feed_version)                              as schedule_feed_version
from matched
group by route_id, direction_id, service_date, date_trunc('hour', arrived_at)
