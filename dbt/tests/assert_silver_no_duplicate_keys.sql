-- The whole point of the silver MERGE: (vehicle_id, event_timestamp) is
-- unique. If this ever returns rows, the backfill is not idempotent.
select vehicle_id, event_timestamp, count(*) as n
from {{ source('silver', 'vehicle_positions') }}
group by vehicle_id, event_timestamp
having count(*) > 1
