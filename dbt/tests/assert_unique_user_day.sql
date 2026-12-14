-- int_user_daily_activity must have one row per account per day.
-- Guards the incremental logic: a bad partition overwrite would create duplicates.

select activity_date, did, count() as rows
from {{ ref('int_user_daily_activity') }}
group by activity_date, did
having rows > 1
