# Databricks notebook source
# MAGIC %md
# MAGIC # 12 — Fill a long gap in small runs
# MAGIC
# MAGIC Loads every hour between `range_start` and `range_end` that Bronze has
# MAGIC no succeeded ingest for, by calling notebook 05 with `build=false` on
# MAGIC runs of at most `chunk_hours` hours (Free Edition's driver runs out of
# MAGIC heap on longer runs). Once a day's hours are in, Silver and Gold are
# MAGIC rebuilt for that day once. `max_days` caps one run so a long gap can
# MAGIC be spread over several days of free compute; re-running picks up where
# MAGIC the last run stopped, since loaded hours are skipped.

# COMMAND ----------

# DBTITLE 1,Parameters
import datetime as dt

dbutils.widgets.text("range_start", "2026-11-27T00", "First hour (UTC, YYYY-MM-DDTHH)")
dbutils.widgets.text("range_end", "2026-12-17T23", "Last hour (UTC, YYYY-MM-DDTHH)")
dbutils.widgets.text("chunk_hours", "4", "Hours per run")
dbutils.widgets.text("max_days", "3", "Days per notebook run")


def _hour(text):
    return dt.datetime.strptime(text, "%Y-%m-%dT%H").replace(tzinfo=dt.timezone.utc)


RANGE_START = _hour(dbutils.widgets.get("range_start"))
RANGE_END = _hour(dbutils.widgets.get("range_end"))
CHUNK_HOURS = int(dbutils.widgets.get("chunk_hours"))
MAX_DAYS = int(dbutils.widgets.get("max_days"))

# COMMAND ----------

# DBTITLE 1,Make the repo package importable
import os
import sys

repo_root = os.path.dirname(os.getcwd())
src_path = os.path.join(repo_root, "src")
if src_path not in sys.path:
    sys.path.insert(0, src_path)

spark.sql("USE CATALOG github_observatory")

# COMMAND ----------

# DBTITLE 1,Find the hours Bronze is missing
from github_observatory.ingestion.backfill_plan import hour_range, plan_chunks
from github_observatory.ingestion.bronze_ingest import (
    create_bronze_tables,
    ingested_source_files,
)
from github_observatory.ingestion.download_gharchive import archive_filename

create_bronze_tables(spark)
all_hours = hour_range(RANGE_START, RANGE_END)
done = ingested_source_files(spark, [archive_filename(h) for h in all_hours])
missing = [h for h in all_hours if archive_filename(h) not in done]
days = sorted({h.date() for h in missing})[:MAX_DAYS]
todo = [h for h in missing if h.date() in days]
print(f"{len(missing)} of {len(all_hours)} hours missing; this run: {len(todo)} hours on {days}")

# COMMAND ----------

# DBTITLE 1,Load Bronze in small runs, then rebuild each day once
from github_observatory.gold.metrics import build_gold, create_gold_tables
from github_observatory.silver.transforms import build_silver, create_silver_tables

create_silver_tables(spark)
create_gold_tables(spark)

failures = []
for day in days:
    for start, count in plan_chunks([h for h in todo if h.date() == day], CHUNK_HOURS):
        args = {"start": start.strftime("%Y-%m-%dT%H"), "hours": str(count), "build": "false"}
        try:
            out = dbutils.notebook.run("./05_backfill", 3600, args)
            print(f"{args['start']} x{count}: {out}")
        except Exception as exc:  # keep going; the summary lists it
            failures.append((args["start"], count, f"{type(exc).__name__}: {exc}"[:300]))
            print(f"{args['start']} x{count}: FAILED {failures[-1][2]}")
    where = f"source_date = DATE'{day.isoformat()}'"
    silver = build_silver(spark, where=where)
    gold = build_gold(spark, where=where)
    print(f"{day}: silver/gold rebuilt; gold {gold}")

# COMMAND ----------

# DBTITLE 1,Summary
from pyspark.sql import functions as F

lo, hi = RANGE_START.replace(tzinfo=None), RANGE_END.replace(tzinfo=None)
gold_hours = (
    spark.table("github_observatory.gold.ecosystem_hourly")
    .filter((F.col("event_hour") >= lo) & (F.col("event_hour") <= hi))
    .count()
)
left = len(missing) - len(todo) + sum(c for _, c, _ in failures)
print(f"gold hours in range: {gold_hours}/{len(all_hours)}; runs failed: {len(failures)}")
for f in failures:
    print("FAILED", *f)
dbutils.notebook.exit(
    f"gold {gold_hours}/{len(all_hours)}, failed runs {len(failures)}, "
    f"days done {len(days)}, {left} hours still to load"
)
