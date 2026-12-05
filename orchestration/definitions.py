"""Dagster definitions: collector asset -> dbt assets, on an hourly schedule.

Run locally:  dagster dev        (from the repo root; needs `pip install -r requirements-dagster.txt -e .`)

The collector asset uses the key ["raw", "rss_items"], which is exactly the key dagster-dbt
derives for the dbt source `raw.rss_items`, so the lineage graph connects collection to every
dbt model without extra wiring.
"""

import os
import tempfile
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    MaterializeResult,
    ScheduleDefinition,
    asset,
    define_asset_job,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from gnews_collector.cli import collect

def _bootstrap_gcp_credentials() -> None:
    """Dagster+ has no `gcloud` login: accept the service-account JSON as an env var / secret
    (GCP_SA_KEY_JSON) and expose it as a key file, which the BigQuery client and dbt (ADC) both read."""
    raw = os.environ.get("GCP_SA_KEY_JSON")
    if raw and not os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w") as fh:
            fh.write(raw)
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = path


_bootstrap_gcp_credentials()

DBT_DIR = Path(__file__).resolve().parent.parent / "dbt"
dbt_project = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR)
dbt_project.prepare_if_dev()  # (re)builds target/manifest.json during `dagster dev`


@asset(key=["raw", "rss_items"], group_name="collect", compute_kind="python")
def raw_rss_items(context: AssetExecutionContext) -> MaterializeResult:
    """Fetch all configured Google News feeds and append one snapshot to BigQuery."""
    rows = collect()
    context.log.info("collected %d rows", rows)
    return MaterializeResult(metadata={"rows_loaded": rows})


@dbt_assets(manifest=dbt_project.manifest_path)
def news_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


hourly_job = define_asset_job("hourly_news_refresh", selection=AssetSelection.all())

# Dagster+ is the pipeline's orchestrator and runs this schedule from deployment on.
# The GitHub Actions cron was removed (collect-and-transform.yml is manual-only now),
# so there is exactly one scheduler and snapshots are collected once an hour.
hourly_schedule = ScheduleDefinition(
    job=hourly_job,
    cron_schedule="7 * * * *",
    default_status=DefaultScheduleStatus.RUNNING,
)

defs = Definitions(
    assets=[raw_rss_items, news_dbt_assets],
    jobs=[hourly_job],
    schedules=[hourly_schedule],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
