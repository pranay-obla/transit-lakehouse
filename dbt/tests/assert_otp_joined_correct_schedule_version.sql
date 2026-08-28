-- OTP must never resolve against a schedule release that was not in
-- force on the service date. This is the guard on hard part #3 holding
-- all the way through to gold.
select o.route_id, o.service_date, o.schedule_feed_version,
       f.feed_start_date, f.feed_end_date
from {{ ref('gold_on_time_performance') }} o
join {{ source('silver', 'gtfs_feed_versions') }} f
  on o.schedule_feed_version = f.feed_version
where o.service_date < f.feed_start_date
   or (f.feed_end_date is not null and o.service_date > f.feed_end_date)
