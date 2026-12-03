-- Every article in the window with its four 0..1 signals and a 0..100 composite score.
--   prominence : how high and how long it sat on Google News feeds
--   authority  : editorial weight of the outlet (seeds/source_authority.csv)
--   freshness  : exponential decay on age, half-life `freshness_half_life_hours`
--   repetition : how many distinct outlets cover the same story (cross-source repetition)
with authority as (

    -- seed domains match the exact host or any subdomain (www., edition., ...)
    select
        a.article_id,
        max(s.authority_score) as authority_score
    from {{ ref('int_articles') }} as a
    inner join {{ ref('source_authority') }} as s
        on a.source_domain = s.source_domain
        or ends_with(a.source_domain, '.' || s.source_domain)
    group by a.article_id

),

cluster_stats as (

    select
        c.cluster_id,
        count(distinct a.source_name) as cluster_sources,
        count(*) as cluster_articles
    from {{ ref('int_story_clusters') }} as c
    inner join {{ ref('int_articles') }} as a using (article_id)
    group by c.cluster_id

),

signals as (

    select
        a.article_id,
        a.title,
        a.source_name,
        a.source_domain,
        a.link,
        a.published_at,
        a.first_seen_at,
        a.last_seen_at,
        a.best_rank,
        a.hours_seen,
        a.feeds_count,
        c.cluster_id,
        cs.cluster_sources,
        cs.cluster_articles,
        a.as_of,

        0.6 * a.avg_position_score
            + 0.4 * least(1.0, a.hours_seen / {{ var('persistence_cap_hours') }}) as prominence_score,

        coalesce(au.authority_score, {{ var('default_authority') }}) as authority_score,

        exp(
            -ln(2)
            * greatest(timestamp_diff(a.as_of, coalesce(a.published_at, a.first_seen_at), minute), 0) / 60.0
            / {{ var('freshness_half_life_hours') }}
        ) as freshness_score,

        -- Google's related-outlet list (max 5) is a second opinion on coverage; our own
        -- cluster can exceed it when several feeds carry the same story
        least(
            1.0,
            ln(1 + greatest(cs.cluster_sources, a.related_outlets))
                / ln(1 + {{ var('repetition_cap_sources') }})
        ) as repetition_score
    from {{ ref('int_articles') }} as a
    inner join {{ ref('int_story_clusters') }} as c using (article_id)
    inner join cluster_stats as cs using (cluster_id)
    left join authority as au using (article_id)

),

scored as (

    select
        *,
        100 * (
            {{ var('weight_prominence') }} * prominence_score
            + {{ var('weight_authority') }} * authority_score
            + {{ var('weight_freshness') }} * freshness_score
            + {{ var('weight_repetition') }} * repetition_score
        ) as score
    from signals

)

select
    row_number() over (order by score desc, published_at desc, article_id) as article_rank,
    *
from scored
