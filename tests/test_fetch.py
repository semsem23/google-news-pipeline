from datetime import datetime, timezone
from pathlib import Path

import pytest

from gnews_collector.config import Feed, build_feeds
from gnews_collector.fetch import parse_feed

FIXTURE = Path(__file__).parent / "fixtures" / "top_stories.xml"
NOW = datetime(2026, 12, 2, 11, 0, tzinfo=timezone.utc)


def test_parse_feed_rows():
    rows = parse_feed(FIXTURE.read_bytes(), Feed("top_stories", "u"), NOW)
    assert [r["feed_rank"] for r in rows] == [1, 2]
    first = rows[0]
    assert first["guid"] == "AAA"
    assert first["source_name"] == "Reuters"
    assert first["source_url"] == "https://www.reuters.com"
    assert first["published_at"] == "2026-12-02T10:00:00+00:00"
    assert first["fetched_at"] == NOW.isoformat()
    assert first["description"].count("<li>") == 2


def test_build_feeds_urls():
    feeds = build_feeds(
        {
            "edition": {"hl": "fr", "gl": "FR", "ceid": "FR:fr"},
            "feeds": [
                {"key": "top", "type": "top"},
                {"key": "w", "type": "topic", "topic": "WORLD"},
                {"key": "s", "type": "search", "q": "data engineering when:1d"},
            ],
        }
    )
    assert feeds[0].url == "https://news.google.com/rss?hl=fr&gl=FR&ceid=FR%3Afr"
    assert "/topic/WORLD?" in feeds[1].url
    assert "q=data%20engineering%20when%3A1d" in feeds[2].url


def test_build_feeds_rejects_duplicates_and_unknown():
    with pytest.raises(ValueError):
        build_feeds({"feeds": [{"key": "a", "type": "top"}, {"key": "a", "type": "top"}]})
    with pytest.raises(ValueError):
        build_feeds({"feeds": [{"key": "a", "type": "nope"}]})
