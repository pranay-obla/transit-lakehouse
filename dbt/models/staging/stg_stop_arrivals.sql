{{ config(materialized='table') }}

-- Actual arrival at a stop, derived from vehicle positions.
--
-- GTFS-RT has no "arrived" event. The standard derivation is the first
-- moment a vehicle reports STOPPED_AT a given stop on a given trip. A
-- vehicle can report STOPPED_AT the same stop across several consecutive
-- polls, and can legitimately return to a stop later in a loop route, so
-- this takes the first ping of each *contiguous run* rather than the
-- global minimum -- otherwise a loop route reports one arrival per trip
-- instead of two.

with positions as (
    select
        vehicle_id, trip_id, route_id, direction_id, service_date,
        stop_id, stop_name, current_stop_sequence, current_status,
        event_timestamp, occupancy_status
    from {{ ref('stg_vehicle_positions') }}
    where stop_id is not null
      and trip_id is not null
),

-- mark where a (trip, stop) run changes, so consecutive pings at the
-- same stop collapse into one visit
flagged as (
    select
        *,
        lag(stop_id)   over (partition by vehicle_id, trip_id, service_date
                             order by event_timestamp) as prev_stop_id,
        lag(current_status) over (partition by vehicle_id, trip_id, service_date
                             order by event_timestamp) as prev_status
    from positions
),

runs as (
    select
        *,
        sum(case when stop_id is distinct from prev_stop_id
                  or current_status is distinct from prev_status
                 then 1 else 0 end)
            over (partition by vehicle_id, trip_id, service_date
                  order by event_timestamp
                  rows between unbounded preceding and current row) as run_id
    from flagged
)

select
    vehicle_id,
    trip_id,
    route_id,
    direction_id,
    service_date,
    stop_id,
    max(stop_name)                          as stop_name,
    max(current_stop_sequence)              as stop_sequence,
    min(event_timestamp)                    as arrived_at,
    max(event_timestamp)                    as departed_at,
    -- dwell is only meaningful for a run we actually observed both ends of
    to_unixtime(max(event_timestamp))
      - to_unixtime(min(event_timestamp))   as dwell_seconds,
    count(*)                                as pings_at_stop,
    max(occupancy_status)                   as occupancy_status
from runs
where current_status = 'STOPPED_AT'
group by vehicle_id, trip_id, route_id, direction_id, service_date, stop_id, run_id
