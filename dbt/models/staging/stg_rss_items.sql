-- One row per feed item per snapshot, cleaned up.
with src as (

    select * from {{ source('raw', 'rss_items') }}
    where guid is not null and title is not null

),

named as (

    select
        *,
        coalesce(nullif(trim(source_name), ''), 'unknown') as clean_source_name
    from src

)

select
    to_hex(md5(guid)) as article_id,
    guid,
    fetched_at,
    feed_key,
    feed_rank,
    -- items in this feed at this snapshot; turns rank into a 0..1 position score
    max(feed_rank) over (partition by fetched_at, feed_key) as feed_size,
    -- Google appends " - Source" to titles; strip it so headlines can be compared across outlets
    trim(
        case
            when ends_with(title, ' - ' || clean_source_name)
                then substr(title, 1, length(title) - length(clean_source_name) - 3)
            else title
        end
    ) as title,
    clean_source_name as source_name,
    lower(net.host(source_url)) as source_domain,
    link,
    published_at,
    -- Google lists related coverage in the description as `<li>..<font>Outlet</font></li>`
    -- (capped at 5 items, so this is a floor on the real coverage, not a count of it)
    (
        select count(distinct trim(o))
        from unnest(regexp_extract_all(coalesce(description, ''), r'<font[^>]*>([^<]+)</font>')) as o
    ) as related_outlets
from named
