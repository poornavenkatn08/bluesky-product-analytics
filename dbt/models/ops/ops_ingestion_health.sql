-- Pipeline health in 5-minute buckets over the last 48 hours (a view, so always current).
-- lag = Bluesky server time -> row stored in ClickHouse. A missing bucket means no data arrived.

select
    toStartOfFiveMinutes(event_time)                                        as bucket,
    count()                                                                 as events,
    uniqExact(did)                                                          as accounts,
    round(quantile(0.5)(dateDiff('millisecond', event_time, ingested_at)) / 1000, 2)  as median_lag_s,
    round(max(dateDiff('millisecond', event_time, ingested_at)) / 1000, 2)  as max_lag_s
from {{ source('bluesky', 'raw_events') }}
where event_time >= now() - interval 48 hour
group by bucket
order by bucket
