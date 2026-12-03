from __future__ import annotations

import logging

from google.cloud import bigquery

from .config import BigQuerySettings

log = logging.getLogger(__name__)

# Raw snapshots older than this are dropped (dbt only reads the last 48h; keeps storage ~free).
# Applies to newly created tables; existing ones: ALTER TABLE ... SET OPTIONS (partition_expiration_days=30)
RETENTION_DAYS = 30

SCHEMA = [
    bigquery.SchemaField("fetched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("feed_key", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("feed_rank", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("guid", "STRING"),
    bigquery.SchemaField("title", "STRING"),
    bigquery.SchemaField("link", "STRING"),
    bigquery.SchemaField("published_at", "TIMESTAMP"),
    bigquery.SchemaField("source_name", "STRING"),
    bigquery.SchemaField("source_url", "STRING"),
    bigquery.SchemaField("description", "STRING"),
]


def ensure_table(client: bigquery.Client, s: BigQuerySettings) -> bigquery.Table:
    ds = bigquery.Dataset(f"{s.project}.{s.raw_dataset}")
    ds.location = s.location
    client.create_dataset(ds, exists_ok=True)
    table = bigquery.Table(f"{s.project}.{s.raw_dataset}.{s.table}", schema=SCHEMA)
    table.time_partitioning = bigquery.TimePartitioning(field="fetched_at", type_=bigquery.TimePartitioningType.DAY, expiration_ms=RETENTION_DAYS * 86_400_000)
    table.clustering_fields = ["feed_key"]
    return client.create_table(table, exists_ok=True)


def load_rows(rows: list[dict], s: BigQuerySettings) -> int:
    """Append one snapshot to the raw table (batch load job: free, unlike streaming inserts)."""
    client = bigquery.Client(project=s.project, location=s.location)
    table = ensure_table(client, s)
    job = client.load_table_from_json(
        rows,
        table,
        job_config=bigquery.LoadJobConfig(schema=SCHEMA, write_disposition=bigquery.WriteDisposition.WRITE_APPEND),
    )
    job.result()
    log.info("loaded %d rows into %s", len(rows), table.full_table_id)
    return len(rows)
