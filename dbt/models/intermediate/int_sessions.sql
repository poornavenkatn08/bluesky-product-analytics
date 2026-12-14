{{ config(
    incremental_strategy = 'insert_overwrite',
    partition_by = 'activity_date',
    order_by = '(activity_date, did, session_number)'
) }}

-- One row per session: a run of public actions (commits) by one account with no gap
-- longer than `session_gap_minutes`. This is a burst of *public actions*, not an app
-- session: reading and scrolling are invisible in this data.
-- Sessions are split at UTC midnight (a known simplification that keeps the model incremental).

with user_days as (
    select
        event_date                                                      as activity_date,
        did,
        arraySort(groupArray(event_time))                               as ts
    from {{ ref('stg_events') }}
    where kind = 'commit'
    {% if is_incremental() %}
      and event_date >= (select max(activity_date) - {{ var('reprocess_days') }} from {{ this }})
    {% endif %}
    group by activity_date, did
),

split as (
    select
        activity_date,
        did,
        -- milliseconds since the previous action (0 for the first)
        arraySplit(
            (t, gap_ms) -> gap_ms > {{ var('session_gap_minutes') }} * 60 * 1000,
            ts,
            arrayDifference(arrayMap(x -> toUnixTimestamp64Milli(x), ts))
        )                                                               as sessions
    from user_days
)

select
    activity_date,
    did,
    toUInt32(session_number)                                            as session_number,
    session[1]                                                          as session_start,
    session[-1]                                                         as session_end,
    dateDiff('second', session[1], session[-1])                         as duration_seconds,
    length(session)                                                     as actions
from split
array join
    sessions                as session,
    arrayEnumerate(sessions) as session_number
