-- Every commit event must land in exactly one session: session action counts per day
-- must add up to the day's commit events. Returns days that disagree.

with commits as (
    select event_date as activity_date, count() as commit_events
    from {{ ref('stg_events') }}
    where kind = 'commit'
    group by activity_date
),
sessions as (
    select activity_date, sum(actions) as session_actions
    from {{ ref('int_sessions') }}
    group by activity_date
)

select c.activity_date, c.commit_events, s.session_actions
from commits as c
left join sessions as s using (activity_date)
where c.commit_events != s.session_actions
