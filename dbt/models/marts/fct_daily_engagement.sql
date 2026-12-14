-- Q2 engagement health: DAU / WAU / MAU and stickiness per UTC day.
-- Counts are of *sampled* accounts (~1 in {{ var('sample_rate') }}); *_estimated columns scale them up.
-- Rolling windows use exact distinct counts via bitmaps of 64-bit DID hashes.

with active as (
    select activity_date, did, active_actions
    from {{ ref('int_user_daily_activity') }}
    where active_actions > 0
),

daily as (
    select
        activity_date,
        groupBitmapState(cityHash64(did))           as users_bm,
        count()                                     as dau,
        sum(active_actions)                         as active_actions
    from active
    group by activity_date
),

coverage as (
    select
        activity_date,
        coverage_pct,
        coverage_pct >= 0.95 and activity_date < today()    as is_complete_day
    from {{ ref('int_daily_coverage') }}
),

rolling as (
    select
        r.activity_date                                                         as activity_date,
        groupBitmapMergeIf(d.users_bm, d.activity_date >= r.activity_date - 6)  as wau,
        groupBitmapMerge(d.users_bm)                                            as mau,
        avg(d.dau)                                                              as avg_dau_28d
    from daily as r
    cross join daily as d
    where d.activity_date between r.activity_date - 27 and r.activity_date
    group by r.activity_date
),

window_quality as (
    select
        r.activity_date                                                         as activity_date,
        countIf(c.is_complete_day and c.activity_date >= r.activity_date - 6)   as complete_days_7d,
        countIf(c.is_complete_day)                                              as complete_days_28d
    from coverage as r
    cross join coverage as c
    where c.activity_date between r.activity_date - 27 and r.activity_date
    group by r.activity_date
),

sessions as (
    select
        activity_date,
        count()                                     as sessions,
        uniqExact(did)                              as accounts_with_sessions,
        quantileExact(0.5)(duration_seconds) / 60   as median_session_minutes
    from {{ ref('int_sessions') }}
    group by activity_date
)

select
    d.activity_date                                         as activity_date,
    c.coverage_pct                                          as coverage_pct,
    c.is_complete_day                                       as is_complete_day,

    d.dau                                                   as dau_sampled,
    r.wau                                                   as wau_sampled,
    r.mau                                                   as mau_sampled,
    d.dau * {{ var('sample_rate') }}                        as dau_estimated,
    r.wau * {{ var('sample_rate') }}                        as wau_estimated,
    r.mau * {{ var('sample_rate') }}                        as mau_estimated,

    q.complete_days_7d = 7                                  as has_full_7d_window,
    q.complete_days_28d = 28                                as has_full_28d_window,
    -- Stickiness only when all 28 days in the window are complete; NULL otherwise.
    if(has_full_28d_window, round(r.avg_dau_28d / r.mau, 4), null)  as stickiness_dau_mau,

    round(d.active_actions / d.dau, 2)                      as actions_per_active_user,
    round(s.sessions / s.accounts_with_sessions, 2)         as sessions_per_account,
    round(s.median_session_minutes, 2)                      as median_session_minutes
from daily as d
inner join rolling        as r using (activity_date)
inner join coverage       as c using (activity_date)
inner join window_quality as q using (activity_date)
left join  sessions       as s using (activity_date)
order by activity_date
