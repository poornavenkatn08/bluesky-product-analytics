-- One row per sampled account seen in the stream, with its creation time when it was
-- created after the PLC sync started (the "PLC window").
--
-- is_new_in_window:
--   true  = did:plc account created inside the PLC window (a genuinely new account)
--   false = did:plc account created before the window started
--   NULL  = did:web or other method: creation time isn't available

with seen as (
    select
        did,
        min(first_event_at)             as first_seen_at,
        max(last_event_at)              as last_seen_at,
        countIf(active_actions > 0)     as active_days,
        sum(active_actions)             as total_active_actions   -- not "active_actions": ClickHouse would
                                                                   -- substitute the alias into countIf above
    from {{ ref('int_user_daily_activity') }}
    group by did
),

genesis as (
    select did, created_at, pds_host
    from {{ source('bluesky', 'plc_genesis') }} final
),

plc_window as (
    select min(created_at) as plc_window_start from genesis
)

select
    s.did                                                       as did,
    splitByChar(':', s.did)[2]                                  as did_method,
    s.first_seen_at                                             as first_seen_at,
    s.last_seen_at                                              as last_seen_at,
    s.active_days                                               as active_days,
    s.total_active_actions                                      as active_actions,
    if(g.did = '', null, g.created_at)                          as created_at,
    if(g.did = '', null, g.pds_host)                            as pds_host_at_creation,
    multiIf(did_method != 'plc', null, g.did != '', true, false) as is_new_in_window,
    if(g.did = '', null,
       round(dateDiff('second', g.created_at, s.first_seen_at) / 3600, 2))
                                                                as hours_from_creation_to_first_seen,
    (select plc_window_start from plc_window)                   as plc_window_start
from seen as s
left join genesis as g on g.did = s.did
