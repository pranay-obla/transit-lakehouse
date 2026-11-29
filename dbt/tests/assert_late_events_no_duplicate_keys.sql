-- A side-output table is still a table.
--
-- late_events used to be written with append(), so replaying a bronze
-- partition re-recorded every late row in it. After a few replays the
-- table held 480 rows for 70 distinct events, and "X% of events arrived
-- beyond the watermark" was measuring the number of replays instead of
-- the feed. It now merges on the same natural key as silver.
--
-- This is the test that would have caught it on day one.
select vehicle_id, event_timestamp, count(*) as n
from {{ source('silver', 'late_events') }}
group by vehicle_id, event_timestamp
having count(*) > 1
