-- Logical check: daily actives can't exceed weekly, and weekly can't exceed monthly.

select activity_date, dau_sampled, wau_sampled, mau_sampled
from {{ ref('fct_daily_engagement') }}
where not (dau_sampled <= wau_sampled and wau_sampled <= mau_sampled)
