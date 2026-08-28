{{ config(materialized='table') }}

-- Dwell time distribution by stop and hour.
--
-- Two caveats that materially change how these numbers should be read,
-- both consequences of dwell being *inferred* from a ~20s poll rather
-- than measured:
--
--   1. A single-ping visit yields dwell_seconds = 0. That means "the
--      vehicle was seen stopped exactly once", not "it did not stop".
--      Those are counted separately rather than averaged in as zeros,
--      which would drag every mean toward zero.
--   2. Resolution is bounded below by the poll interval, so sub-20s
--      dwells are indistinguishable. p50 is reported alongside the mean
--      for that reason.

with arrivals as (
    select *
    from {{ ref('stg_stop_arrivals') }}
    where stop_id is not null
),

measured as (
    select * from arrivals where pings_at_stop > 1
)

select
    a.stop_id,
    max(a.stop_name)                                     as stop_name,
    a.route_id,
    a.direction_id,
    a.service_date,
    date_trunc('hour', a.arrived_at)                     as event_hour,

    count(*)                                             as stop_visits,
    count_if(a.pings_at_stop = 1)                        as single_ping_visits,
    count_if(a.pings_at_stop > 1)                        as measurable_visits,

    -- distribution over visits where both ends were observed
    round(avg(case when a.pings_at_stop > 1 then a.dwell_seconds end), 1)   as avg_dwell_seconds,
    round(approx_percentile(case when a.pings_at_stop > 1
                                 then cast(a.dwell_seconds as double) end, 0.5), 1) as p50_dwell_seconds,
    round(approx_percentile(case when a.pings_at_stop > 1
                                 then cast(a.dwell_seconds as double) end, 0.9), 1) as p90_dwell_seconds,
    max(case when a.pings_at_stop > 1 then a.dwell_seconds end)             as max_dwell_seconds
from arrivals a
group by a.stop_id, a.route_id, a.direction_id, a.service_date,
         date_trunc('hour', a.arrived_at)
