"""Central configuration: Unity Catalog names and paths.

Every module must reference these constants instead of hard-coding
catalog/schema/table names, so a future environment change is a
one-file edit.

``GITHUB_OBSERVATORY_CATALOG`` overrides the catalog name; the
integration tests set it to ``spark_catalog`` so the same three-part
table names resolve against local OSS Spark + Delta.
"""

import os

CATALOG = os.environ.get("GITHUB_OBSERVATORY_CATALOG", "github_observatory")

BRONZE_SCHEMA = f"{CATALOG}.bronze"
SILVER_SCHEMA = f"{CATALOG}.silver"
GOLD_SCHEMA = f"{CATALOG}.gold"

# Unity Catalog Volume where raw GH Archive hours are stored.
# On Databricks serverless this path is FUSE-mounted and writable with
# ordinary Python file APIs. Do NOT use file:/tmp or /dbfs/tmp.
RAW_VOLUME_PATH = "/Volumes/github_observatory/bronze/raw_files"

# Bronze tables
EVENTS_RAW_TABLE = f"{BRONZE_SCHEMA}.events_raw"
EVENTS_QUARANTINE_TABLE = f"{BRONZE_SCHEMA}.events_quarantine"
INGESTION_AUDIT_TABLE = f"{BRONZE_SCHEMA}.ingestion_audit"
SCHEMA_PROFILE_TABLE = f"{BRONZE_SCHEMA}.schema_profile"
# Deep-history aggregates imported from the BigQuery public dataset
# (raw-as-received for that source; see ingestion/bq_history.py).
BQ_ECOSYSTEM_HOURLY_TABLE = f"{BRONZE_SCHEMA}.bq_ecosystem_hourly"
# Pass-2 payload-derived aggregates from Dataproc Serverless Spark
# (see pipelines/gcp_lifecycle_backfill/ + ingestion/bq_lifecycle_history.py).
BQ_LIFECYCLE_HOURLY_TABLE = f"{BRONZE_SCHEMA}.bq_lifecycle_hourly"

# Silver tables
SILVER_EVENTS_TABLE = f"{SILVER_SCHEMA}.events"
SILVER_PR_EVENTS_TABLE = f"{SILVER_SCHEMA}.pr_events"
SILVER_ISSUE_EVENTS_TABLE = f"{SILVER_SCHEMA}.issue_events"
SILVER_REVIEW_EVENTS_TABLE = f"{SILVER_SCHEMA}.review_events"
SILVER_RELEASE_EVENTS_TABLE = f"{SILVER_SCHEMA}.release_events"

# Gold tables/views
GOLD_ECOSYSTEM_HOURLY_TABLE = f"{GOLD_SCHEMA}.ecosystem_hourly"
GOLD_ECOSYSTEM_VELOCITY_VIEW = f"{GOLD_SCHEMA}.ecosystem_velocity"
GOLD_FLOW_DAILY_TABLE = f"{GOLD_SCHEMA}.flow_daily"
GOLD_ACTOR_FIRST_SEEN_TABLE = f"{GOLD_SCHEMA}.actor_first_seen"
GOLD_CONTRIBUTION_DAILY_TABLE = f"{GOLD_SCHEMA}.contribution_daily"
GOLD_ENGAGEMENT_DAILY_TABLE = f"{GOLD_SCHEMA}.engagement_daily"
GOLD_DATA_QUALITY_TABLE = f"{GOLD_SCHEMA}.data_quality"
GOLD_RETENTION_DAILY_TABLE = f"{GOLD_SCHEMA}.actor_retention_daily"
GOLD_NETWORK_DAILY_TABLE = f"{GOLD_SCHEMA}.network_daily"
GOLD_FORECAST_EVAL_TABLE = f"{GOLD_SCHEMA}.forecast_eval"
GOLD_FORECAST_PREDICTIONS_TABLE = f"{GOLD_SCHEMA}.forecast_predictions"

# GH Archive source. NOTE (verified empirically 2026-07-30): the hour
# segment is NOT zero-padded — 2026-07-29-3.json.gz exists while
# 2026-07-29-03.json.gz returns 404.
GHARCHIVE_URL_TEMPLATE = "https://data.gharchive.org/{date}-{hour}.json.gz"

# OpenDigger mirror of the GH Archive format (gharchive.org issue #323).
# Same file naming (unpadded hour) and the same event JSON, collected by
# polling all three pages of the public Events API. Starts 2026-09-06,
# when GH Archive's own collection was already losing most events.
# One hour is ~430-520 MB gzipped (~2.4 GB JSON, ~750k events), about
# 100x a GH Archive hour in late 2026, so it is streamed, never stored.
OPENDIGGER_URL_TEMPLATE = "https://gharchive.open-digger.cn/{date}-{hour}.json.gz"

# Tables for the OpenDigger source. Full per-hour counts are computed
# while streaming; a deterministic 1-in-N sample of events (by event id)
# is kept with the Bronze events_raw columns plus `source`.
OPENDIGGER_HOURLY_TABLE = f"{BRONZE_SCHEMA}.opendigger_hourly"
OPENDIGGER_SAMPLE_TABLE = f"{BRONZE_SCHEMA}.opendigger_sample"
EVENTS_BOTH_SOURCES_VIEW = f"{BRONZE_SCHEMA}.events_both_sources"
GOLD_HOURLY_BY_SOURCE_VIEW = f"{GOLD_SCHEMA}.ecosystem_hourly_by_source"

# GH Archive returns HTTP 403 to the default urllib User-Agent; a
# browser-like UA is required.
HTTP_USER_AGENT = "Mozilla/5.0"
