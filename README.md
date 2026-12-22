# GitHub Engineering Observatory

[![tests](https://github.com/smartofficialintelligence/github-engineering-observatory/actions/workflows/tests.yml/badge.svg)](https://github.com/smartofficialintelligence/github-engineering-observatory/actions/workflows/tests.yml)

A Databricks lakehouse that measures the public GitHub engineering ecosystem
hour by hour, from [GH Archive](https://www.gharchive.org/) event files and
the GH Archive BigQuery mirror, and forecasts where activity goes next.

The study window starts on 2020-01-01: a clean baseline before AI coding
assistants, running through their whole adoption curve. Gold tables also keep
census history back to 2016.

## What it found

* **Bots grew from 0% to 26.6% of public GitHub events** between 2016 and 2025.
* **GitHub's public event feed changed shape in 2025.** Volume stepped down
  in June and October 2025, and from 2025-10-09 to 2025-12-01 (exactly 54
  days) pull request merge signals were stripped from the feed. In that one
  change 831 payload fields disappeared, and commit-level detail never came
  back. Any decade-long comparison has to account for these regimes, and the
  dashboards do.
* **The archive itself has gaps.** Seven collection outages total 42 days;
  2021 alone has four, so naive annual totals for 2021 are short.
* **From about September 2026, GH Archive's own files miss most events.**
  December 2026 hours hold ~4k events and no pushes, against ~750k events an
  hour in OpenDigger's mirror of the same format. The pipeline now keeps both
  sources: see [`docs/opendigger_source.md`](docs/opendigger_source.md).

Evidence and method: [`docs/schema_drift_timeline.md`](docs/schema_drift_timeline.md),
[`docs/normalization_basis.md`](docs/normalization_basis.md),
[`docs/open_questions.md`](docs/open_questions.md).

## Architecture

```mermaid
flowchart LR
    GHA[GH Archive<br/>hourly .json.gz] --> VOL[UC Volume<br/>raw_files]
    BQ[BigQuery<br/>githubarchive.*] --> HIST[Deep-history import<br/>2016 onward]
    OD[OpenDigger mirror<br/>2026-09-06 onward] --> ODB[Bronze<br/>opendigger_hourly,<br/>opendigger_sample]
    VOL --> BRONZE[Bronze<br/>events_raw, quarantine,<br/>ingestion_audit]
    BRONZE --> SILVER[Silver<br/>typed events, issue and<br/>PR lifecycles]
    SILVER --> GOLD[Gold<br/>ecosystem_hourly, flow,<br/>contribution, engagement,<br/>retention, network]
    HIST --> GOLD
    ODB --> GOLD
    GOLD --> FC[Forecasts<br/>MLflow-tracked]
    GOLD --> DASH[AI/BI dashboards]
    FC --> DASH
```

* **Ingestion:** idempotent hourly downloader with sha256 audit records;
  Bronze loads by MERGE on event id, with unparseable lines quarantined and
  non-public or repo-less events flagged in Silver.
* **Silver and Gold:** one SQL implementation per transform, tested against
  local Delta; Gold covers seven pillars (production, flow, rework,
  contribution, engagement, sustainability, network) plus data-quality tables.
* **Deep history:** hourly census metrics from the BigQuery public dataset,
  and a Dataproc Serverless job for PR lifecycle metrics, both with dry-run
  cost gates.
* **Forecasting:** gap-aware statistical baselines (last hour, same hour
  yesterday, same hour last week, 24-hour moving average) evaluated with
  MAE, sMAPE and MASE and logged to MLflow with Unity Catalog as the registry.
* **Dashboards as code:** [`dashboards/`](dashboards/) holds the Observatory
  dashboard (eight pages, including a regime guide) and a pipeline health
  dashboard.
* **Orchestration:** notebook 08 is a schedulable end-to-end hourly refresh.

## Repository layout

```
src/github_observatory/   ingestion, schema profiling, silver, gold, forecasting
notebooks/                01-13: Databricks build, backfill, forecast and refresh notebooks
pipelines/                schema-drift scanner, outage finder, GCP lifecycle backfill
scripts/                  Databricks runner (REST, stdlib only), BigQuery export
dashboards/               AI/BI dashboard definitions
artifacts/                committed profiles, decade census CSVs, provenance
docs/                     metric definitions, schema findings, open questions, build log
tests/unit/               fast tests, no network or Spark
tests/integration/        production MERGE SQL on local Spark + Delta
```

## Running it

Core modules are stdlib-only (Python 3.10+).

```bash
pip install -e ".[dev]"
python -m pytest tests/unit -q          # under a second
python -m pytest tests/integration -q   # real SQL on local Delta, needs Java 17+
```

On Databricks, with `DATABRICKS_HOST` and `DATABRICKS_TOKEN` set:

```bash
python scripts/databricks_run.py check
python scripts/databricks_run.py sync-repo --branch main
python scripts/databricks_run.py run-notebook \
    "/Repos/<me>/github-engineering-observatory/notebooks/01_download_and_profile"
```

Workspace objects: catalog `github_observatory`, schemas `bronze`, `silver`,
`gold`, volume `/Volumes/github_observatory/bronze/raw_files/`, serverless
compute. The full build history and per-step verification notes are in
[`docs/build_log.md`](docs/build_log.md).

## Status and next steps

Built and verified in-workspace in July and August 2026. Planned next:
a learned forecaster backtested against the baselines, deployment as a
Databricks Asset Bundle, and a refresh of the schema-drift scan for late 2026.
