-- Groups articles about the same story by headline similarity.
--   1. tokenise headlines (letters/digits, >= 3 chars, minus stopwords)
--   2. pair articles published within `cluster_window_hours` of each other
--   3. link a pair when token Jaccard similarity >= `cluster_similarity`
--      and they share >= `cluster_min_shared_tokens` tokens
--   4. cluster_id = smallest article_id among an article's matches (itself included)
-- Step 4 is a one-hop approximation of connected components: cheap, deterministic,
-- and good enough for headline-level grouping.
with tokenised as (

    select
        article_id,
        coalesce(published_at, first_seen_at) as event_at,
        array(
            select distinct t
            from unnest(regexp_extract_all(lower(title), r'[\p{L}\p{N}]{3,}')) as t
            where t not in unnest({{ var('stopwords') | tojson }})
        ) as tokens
    from {{ ref('int_articles') }}

),

scored as (

    select
        a.article_id as a_id,
        b.article_id as b_id,
        (select count(*) from unnest(a.tokens) as t where t in unnest(b.tokens)) as shared,
        array_length(a.tokens) as a_len,
        array_length(b.tokens) as b_len
    from tokenised as a
    inner join tokenised as b
        on a.article_id != b.article_id
        and abs(timestamp_diff(a.event_at, b.event_at, hour)) <= {{ var('cluster_window_hours') }}

),

links as (

    select a_id, b_id
    from scored
    where shared >= {{ var('cluster_min_shared_tokens') }}
        and safe_divide(shared, a_len + b_len - shared) >= {{ var('cluster_similarity') }}

)

select
    t.article_id,
    least(t.article_id, coalesce(min(l.b_id), t.article_id)) as cluster_id
from tokenised as t
left join links as l on l.a_id = t.article_id
group by t.article_id
