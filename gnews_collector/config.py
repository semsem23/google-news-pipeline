from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote, urlencode

import yaml

DEFAULT_CONFIG = Path(__file__).resolve().parent.parent / "config" / "feeds.yml"
BASE = "https://news.google.com"


@dataclass(frozen=True)
class Feed:
    key: str
    url: str


def build_feeds(cfg: dict) -> list[Feed]:
    ed = cfg.get("edition", {})
    qs = urlencode({"hl": ed.get("hl", "en-US"), "gl": ed.get("gl", "US"), "ceid": ed.get("ceid", "US:en")})
    feeds: list[Feed] = []
    for f in cfg["feeds"]:
        kind = f["type"]
        if kind == "top":
            url = f"{BASE}/rss?{qs}"
        elif kind == "topic":
            url = f"{BASE}/news/rss/headlines/section/topic/{f['topic']}?{qs}"
        elif kind == "search":
            url = f"{BASE}/rss/search?q={quote(f['q'])}&{qs}"
        else:
            raise ValueError(f"Unknown feed type {kind!r} for feed {f['key']!r}")
        feeds.append(Feed(key=f["key"], url=url))
    keys = [f.key for f in feeds]
    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate feed keys in config")
    return feeds


def load_feeds(path: Path | str | None = None) -> list[Feed]:
    with open(path or DEFAULT_CONFIG, encoding="utf-8") as fh:
        return build_feeds(yaml.safe_load(fh))


@dataclass(frozen=True)
class BigQuerySettings:
    project: str
    raw_dataset: str
    table: str
    location: str

    @classmethod
    def from_env(cls) -> "BigQuerySettings":
        project = os.environ.get("GCP_PROJECT_ID")
        if not project:
            raise RuntimeError("GCP_PROJECT_ID is not set")
        return cls(
            project=project,
            raw_dataset=os.environ.get("BQ_RAW_DATASET", "news_raw"),
            table=os.environ.get("BQ_RAW_TABLE", "rss_items"),
            location=os.environ.get("BQ_LOCATION", "US"),
        )
