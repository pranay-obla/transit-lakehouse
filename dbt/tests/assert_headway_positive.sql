-- Headway is derived from lag() over arrival time, so a NEGATIVE value
-- means the ordering assumption broke and the model is wrong.
--
-- Zero is not a bug. Several distinct vehicles routinely report
-- STOPPED_AT the same stop in the same feed snapshot -- observed here
-- with four buses (y1292, y1286, y1284, y1317) at stop 64 on route 749
-- at the same instant. At a 20-second poll interval that is genuinely
-- unresolvable, and it is also the most extreme form of bunching there
-- is, which gold_bunching correctly flags at headway_ratio = 0.
select route_id, stop_id, service_date, event_hour, min_headway_seconds
from {{ ref('gold_headway_adherence') }}
where min_headway_seconds < 0
