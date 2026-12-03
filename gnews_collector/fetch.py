from __future__ import annotations

import logging
import time
from calendar import timegm
from datetime import datetime, timezone

import feedparser
import requests

from .config import Feed

log = logging.getLogger(__name__)
USER_AGENT = "Mozilla/5.0 (compatible; google-news-pipeline/0.1)"


def _ts(struct) -> str | None:
    if not struct:
        return None
    return datetime.fromtimestamp(timegm(struct), tz=timezone.utc).isoformat()


def parse_feed(content: bytes, feed: Feed, fetched_at: datetime) -> list[dict]:
    """Turn raw RSS bytes into raw-table rows. `feed_rank` is the 1-based position in the feed."""
    parsed = feedparser.parse(content)
    rows = []
    for rank, e in enumerate(parsed.entries, start=1):
        src = e.get("source") or {}
        rows.append(
            {
                "fetched_at": fetched_at.isoformat(),
                "feed_key": feed.key,
                "feed_rank": rank,
                "guid": e.get("id") or e.get("guid") or e.get("link"),
                "title": e.get("title"),
                "link": e.get("link"),
                "published_at": _ts(e.get("published_parsed")),
                "source_name": src.get("title"),
                "source_url": src.get("href"),
                "description": e.get("summary"),
            }
        )
    return rows


def fetch_feed(feed: Feed, fetched_at: datetime, session: requests.Session, retries: int = 3) -> list[dict]:
    last: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(feed.url, timeout=30)
            resp.raise_for_status()
            return parse_feed(resp.content, feed, fetched_at)
        except requests.RequestException as exc:
            last = exc
            log.warning("feed %s attempt %d/%d failed: %s", feed.key, attempt, retries, exc)
            time.sleep(2 * attempt)
    raise RuntimeError(f"feed {feed.key} failed after {retries} attempts") from last


def fetch_all(feeds: list[Feed]) -> tuple[list[dict], list[str]]:
    """Fetch every feed with one shared fetched_at (the snapshot time). Returns (rows, failed_feed_keys)."""
    fetched_at = datetime.now(timezone.utc).replace(microsecond=0)
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    rows: list[dict] = []
    failed: list[str] = []
    for i, feed in enumerate(feeds):
        if i:
            time.sleep(1.5)  # Google News answers 429 to bursts
        try:
            got = fetch_feed(feed, fetched_at, session)
            log.info("feed %-14s %3d items", feed.key, len(got))
            rows.extend(got)
        except Exception as exc:  # one bad feed must not lose the others
            log.error("%s", exc)
            failed.append(feed.key)
    return rows, failed
