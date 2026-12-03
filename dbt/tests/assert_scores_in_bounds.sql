-- Fails if any signal is outside 0..1 or the composite score outside 0..100.
select article_id
from {{ ref('fct_article_rankings') }}
where score not between 0 and 100
    or prominence_score not between 0 and 1
    or authority_score not between 0 and 1
    or freshness_score not between 0 and 1
    or repetition_score not between 0 and 1
