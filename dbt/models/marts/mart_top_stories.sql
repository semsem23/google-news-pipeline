-- The headline list: one row per story (cluster), represented by its best-scoring article.
with best as (

    select *
    from {{ ref('fct_article_rankings') }}
    qualify row_number() over (partition by cluster_id order by score desc, article_id) = 1

)

select
    row_number() over (order by score desc, published_at desc, article_id) as story_rank,
    cluster_id,
    title,
    source_name,
    link,
    published_at,
    cluster_sources as outlets_covering,
    cluster_articles as articles_in_story,
    round(score, 2) as score,
    round(prominence_score, 3) as prominence_score,
    round(authority_score, 3) as authority_score,
    round(freshness_score, 3) as freshness_score,
    round(repetition_score, 3) as repetition_score,
    as_of
from best
qualify story_rank <= {{ var('top_n') }}
order by story_rank
