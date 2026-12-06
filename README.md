# google-news-pipeline

Collects Google News RSS every hour, stores each snapshot in BigQuery, and uses dbt to rank articles by
**prominence, authoritativeness, freshness and cross-source repetition**. Orchestrated by **Dagster+**
(hourly schedule, lineage, run history); GitHub Actions deploys it and keeps a manual fallback run.

```
Google News RSS ──(Python, hourly)──> BigQuery news_raw.rss_items ──(dbt)──> news_analytics.*
  9 feeds (config/feeds.yml)            append-only snapshots             staging → intermediate → marts
```

## Layout

| Path | What |
|---|---|
| `gnews_collector/` | Fetch + parse feeds, batch-load into a day-partitioned, feed-clustered BigQuery table |
| `config/feeds.yml` | Edition (`hl/gl/ceid`) and feeds: top stories, topics, or search queries |
| `dbt/` | `stg_rss_items` → `int_articles`, `int_story_clusters` → `fct_article_rankings`, `mart_top_stories` |
| `dbt/seeds/source_authority.csv` | Outlet authority scores (0–1) by domain |
| `orchestration/` | Dagster: `raw/rss_items` asset → dbt assets, hourly schedule (Dagster+) |
| `.github/workflows/` | `dagster-deploy.yml` (deploy to Dagster+ on push to `main`), `ci.yml` (pytest + `dbt parse`), `collect-and-transform.yml` (manual fallback, no cron) |

## The ranking

`score = 100 × (0.30·prominence + 0.20·authority + 0.25·freshness + 0.25·repetition)` — every signal is 0..1.
Weights and all knobs are `vars` in [dbt/dbt_project.yml](dbt/dbt_project.yml) (a test enforces weights sum to 1).

| Signal | How it's computed |
|---|---|
| Prominence | `0.6 ×` average position in the feed (1 = top) `+ 0.4 ×` persistence (hours on a feed, capped at 12) |
| Authority | `source_authority` seed, matched on outlet domain (subdomains included); unknown outlets get `default_authority` (0.4) |
| Freshness | Exponential decay on age, half-life 12 h |
| Repetition | `ln(1+n)/ln(1+6)`, n = distinct outlets in the story: max of our headline clustering and Google's related-outlet list |

Notes on the design:
- "Now" is the newest snapshot, not the wall clock, so a stalled collector doesn't skew freshness.
- Google already collapses a story to one item per feed and lists at most **5** related outlets, so that list
  alone saturates. `int_story_clusters` groups headlines by token Jaccard similarity (one-hop approximation
  of connected components) so coverage can exceed 5 once you add search feeds or multiple editions.
- `mart_top_stories` keeps one row per story (best-scoring article); `fct_article_rankings` keeps every article.

## Setup

```bash
python -m venv .venv && .venv\Scripts\activate
pip install -r requirements-dev.txt && pip install -e . --no-deps
cp .env.example .env            # set GCP_PROJECT_ID (and export the variables)
gcloud auth application-default login

python -m gnews_collector --dry-run   # fetch + parse only
python -m gnews_collector             # load one snapshot (creates dataset/table if missing)

cd dbt && dbt seed && dbt build
dbt source freshness            # warns after 3h without data
```

Behind a TLS-intercepting proxy, install `pip-system-certs` first.

## Orchestration: Dagster+

Dagster+ (Serverless) is the **only scheduler**: job `hourly_news_refresh` runs at `:07` every hour
(`raw/rss_items` collector asset, then all dbt models). The GitHub cron was removed, so nothing collects twice.

**Deploy:** every push to `main` runs `.github/workflows/dagster-deploy.yml`, which builds the dbt manifest
(`dbt parse`, no BigQuery connection) and deploys the code location from `dagster_cloud.yaml`.

**Secrets / variables to configure**

| Where | Name | Value |
|---|---|---|
| GitHub (repo secret) | `DAGSTER_CLOUD_API_TOKEN` | Dagster+ agent token (`gh secret set DAGSTER_CLOUD_API_TOKEN`) |
| Dagster+ (env variable, secret) | `GCP_SA_KEY_B64` | **Base64 of the whole service-account key file** (BigQuery Data Editor + Job User). `GCP_SA_KEY_JSON` (raw JSON) also works but multi-line pastes often get mangled. Make it with `[Convert]::ToBase64String([IO.File]::ReadAllBytes("key.json")) \| Set-Clipboard` |
| Dagster+ (env variable) | `GCP_PROJECT_ID` | Your GCP project |
| Dagster+ (env variable, optional) | `BQ_RAW_DATASET`, `BQ_DATASET`, `BQ_LOCATION` | Default `news_raw`, `news_analytics`, `US` |

**Manual fallback:** if Dagster+ is down, run the `Collect and transform` workflow from the Actions tab
(needs the `GCP_SA_KEY` secret and `GCP_PROJECT_ID` variable). Don't leave Dagster's schedule running while you
do this repeatedly, or you'll get extra snapshots (harmless but redundant).

**Local development**

```bash
pip install -r requirements.txt && pip install -e . --no-deps
dagster dev      # reads .env; set DAGSTER_HOME to persist runs
```

Running locally uses the same code location but the schedule only fires inside a running `dagster dev` process.
