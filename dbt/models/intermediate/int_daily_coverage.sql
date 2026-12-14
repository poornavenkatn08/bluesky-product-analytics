{{ config(
    incremental_strategy = 'insert_overwrite',
    partition_by = 'activity_date',
    order_by = 'activity_date'
) }}

-- How complete each UTC day's collection is. A minute counts as covered if at least one
-- event arrived in it (~50 sampled events/sec, so an empty minute means the pipeline was down).
-- Marts use this to flag days that shouldn't be compared with full days.

select
    event_date                                              as activity_date,
    count()                                                 as events,
    uniqExact(toStartOfMinute(event_time))                  as minutes_with_data,
    round(minutes_with_data / 1440, 4)                      as coverage_pct
from {{ ref('stg_events') }}
{% if is_incremental() %}
where event_date >= (select max(activity_date) - {{ var('reprocess_days') }} from {{ this }})
{% endif %}
group by activity_date
