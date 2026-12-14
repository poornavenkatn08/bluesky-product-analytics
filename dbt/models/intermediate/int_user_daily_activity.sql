{{ config(
    incremental_strategy = 'insert_overwrite',
    partition_by = 'activity_date',
    order_by = '(activity_date, did)'
) }}

-- One row per account per UTC day with any event.
-- Incremental: each run rebuilds the last `reprocess_days` days in full (whole-day partitions are replaced).

select
    event_date                                              as activity_date,
    did,
    countIf(is_active_action)                               as active_actions,
    countIf(action_type = 'post'   and operation = 'create') as posts,
    countIf(action_type = 'reply'  and operation = 'create') as replies,
    countIf(action_type = 'like'   and operation = 'create') as likes,
    countIf(action_type = 'repost' and operation = 'create') as reposts,
    countIf(action_type = 'follow' and operation = 'create') as follows,
    countIf(action_type = 'block'  and operation = 'create') as blocks,
    countIf(operation = 'delete')                           as deletes,
    countIf(action_type = 'third_party')                    as third_party_events,
    count()                                                 as total_events,
    min(event_time)                                         as first_event_at,
    max(event_time)                                         as last_event_at
from {{ ref('stg_events') }}
{% if is_incremental() %}
where event_date >= (select max(activity_date) - {{ var('reprocess_days') }} from {{ this }})
{% endif %}
group by activity_date, did
