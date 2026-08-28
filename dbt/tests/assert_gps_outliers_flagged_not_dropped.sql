-- Outliers must survive into silver with a reason attached. A row that
-- is flagged but has no reason (or vice versa) means the flagging logic
-- and the reason logic have drifted apart.
select vehicle_id, event_timestamp, is_gps_outlier, gps_outlier_reason
from {{ source('silver', 'vehicle_positions') }}
where is_gps_outlier != (gps_outlier_reason is not null)
