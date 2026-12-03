-- One row per article (guid) over the lookback window, with its feed-position history.
-- "now" is the newest snapshot, not the wall clock, so results are reproducible and
-- a stalled collector doesn't make everything look stale.
with bounds as (

    select max(fetched_at) as as_of from {{ ref('stg_rss_items') }}

),

windowed as (

    select s.*, b.as_of
    from {{ ref('stg_rss_items') }} as s
    cross join bounds as b
    where s.fetched_at >= timestamp_sub(b.as_of, interval {{ var('lookback_hours') }} hour)

)

select
    article_id,
    -- latest observed values win
    array_agg(title order by fetched_at desc limit 1)[offset(0)] as title,
    array_agg(source_name order by fetched_at desc limit 1)[offset(0)] as source_name,
    array_agg(source_domain order by fetched_at desc limit 1)[offset(0)] as source_domain,
    array_agg(link order by fetched_at desc limit 1)[offset(0)] as link,
    max(published_at) as published_at,
    min(fetched_at) as first_seen_at,
    max(fetched_at) as last_seen_at,
    -- prominence inputs
    min(feed_rank) as best_rank,
    avg(1 - safe_divide(feed_rank - 1, feed_size)) as avg_position_score,
    count(distinct timestamp_trunc(fetched_at, hour)) as hours_seen,
    count(distinct feed_key) as feeds_count,
    -- distinct outlets in Google's own related-coverage list (max 5)
    max(related_outlets) as related_outlets,
    any_value(as_of) as as_of
from windowed
group by article_id
