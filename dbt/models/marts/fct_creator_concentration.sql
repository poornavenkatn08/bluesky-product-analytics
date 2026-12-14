-- Q3 creator concentration: how much of each day's original posting (replies excluded)
-- comes from the most active posters. Computed among sampled accounts; because sampling is
-- by account, the shares estimate the shares for the whole network.

with per_day as (
    select
        activity_date,
        count()                                 as posters,
        sum(posts)                              as original_posts,
        quantileExact(0.5)(posts)               as median_posts_per_poster,
        arrayReverseSort(groupArray(posts))     as sorted_posts
    from {{ ref('int_user_daily_activity') }}
    where posts > 0
    group by activity_date
)

select
    p.activity_date                                     as activity_date,
    c.is_complete_day                                   as is_complete_day,
    p.posters                                           as posters_sampled,
    p.original_posts                                    as original_posts_sampled,
    p.median_posts_per_poster                           as median_posts_per_poster,
    round(arraySum(arraySlice(p.sorted_posts, 1, toUInt64(ceil(p.posters * 0.01)))) / p.original_posts, 4)
                                                        as top_1pct_share,
    round(arraySum(arraySlice(p.sorted_posts, 1, toUInt64(ceil(p.posters * 0.10)))) / p.original_posts, 4)
                                                        as top_10pct_share
from per_day as p
inner join (
    select activity_date, coverage_pct >= 0.95 and activity_date < today() as is_complete_day
    from {{ ref('int_daily_coverage') }}
) as c using (activity_date)
order by activity_date
