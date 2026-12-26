-- Reconciliation: DAU in the mart must equal a hand-written count straight from the raw table.
-- Returns the days that disagree (the test passes when it returns no rows).
-- Closed days only (ended over an hour ago): the current day keeps receiving events
-- while dbt runs, so its counts can't be compared at a single moment.

with from_raw as (
    select
        toDate(event_time)  as activity_date,
        uniqExact(did)      as dau_raw
    from {{ source('bluesky', 'raw_events') }} final
    where toDate(event_time) < toDate(now() - interval 1 hour)
      and operation = 'create'
      and collection in ('app.bsky.feed.post', 'app.bsky.feed.like',
                         'app.bsky.feed.repost', 'app.bsky.graph.follow')
    group by activity_date
)

select m.activity_date, m.dau_sampled, r.dau_raw
from {{ ref('fct_daily_engagement') }} as m
inner join from_raw as r using (activity_date)
where m.dau_sampled != r.dau_raw
