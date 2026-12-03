from __future__ import annotations

import argparse
import logging
import sys

from .bq import load_rows
from .config import BigQuerySettings, load_feeds
from .fetch import fetch_all


def collect(config_path: str | None = None, dry_run: bool = False) -> int:
    """Fetch all feeds and load one snapshot. Returns the number of rows collected."""
    feeds = load_feeds(config_path)
    rows, failed = fetch_all(feeds)
    if not rows:
        raise RuntimeError(f"No rows collected; failed feeds: {failed}")
    if failed:
        logging.getLogger(__name__).warning("partial snapshot, failed feeds: %s", failed)
    if dry_run:
        print(f"[dry-run] {len(rows)} rows from {len(feeds) - len(failed)} feeds; sample: {rows[0]['title']!r}")
    else:
        load_rows(rows, BigQuerySettings.from_env())
    return len(rows)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Collect Google News RSS into BigQuery")
    p.add_argument("--config", help="path to feeds.yml (default: config/feeds.yml)")
    p.add_argument("--dry-run", action="store_true", help="fetch and parse only; do not write to BigQuery")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        collect(args.config, args.dry_run)
    except Exception as exc:
        logging.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
