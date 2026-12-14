{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by = 'activity_date',
    order_by = '(activity_date, app_namespace)'
) }}

-- Q4 ecosystem: share of public actions written by each app namespace per UTC day.
-- app.bsky = Bluesky itself; anything else is another app built on the same network (AT Protocol).
-- Counts are of sampled accounts; shares are unaffected by sampling.

select
    event_date                                                          as activity_date,
    app_namespace,
    app_namespace = 'app.bsky'                                          as is_bluesky,
    count()                                                             as events_sampled,
    uniqExact(did)                                                      as accounts_sampled,
    round(events_sampled / sum(events_sampled) over (partition by activity_date), 6)
                                                                        as share_of_events
from {{ ref('stg_events') }}
where kind = 'commit'
{% if is_incremental() %}
  and event_date >= (select max(activity_date) - {{ var('reprocess_days') }} from {{ this }})
{% endif %}
group by activity_date, app_namespace
