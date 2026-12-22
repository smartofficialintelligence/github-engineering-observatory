# Databricks notebook source
# MAGIC %md
# MAGIC # 13 — OpenDigger source: test one hour, or load a range
# MAGIC
# MAGIC Streams OpenDigger hours (the GH Archive-format mirror that starts
# MAGIC 2026-09-06) into `bronze.opendigger_hourly` (full counts) and
# MAGIC `bronze.opendigger_sample` (1 event in `modulus`, by event id). No
# MAGIC file is stored; one hour is ~470 MB compressed and is read once.
# MAGIC
# MAGIC * `target = scratch` writes `bronze.scratch_opendigger_*` instead, so a
# MAGIC   test leaves the real tables untouched. Drop them afterwards with the
# MAGIC   last cell.
# MAGIC * `target = real` writes the real tables and (re)creates the views
# MAGIC   `bronze.events_both_sources` and `gold.ecosystem_hourly_by_source`.
# MAGIC
# MAGIC Already-loaded hours are skipped, so a range can be loaded over several
# MAGIC runs. `max_hours` caps one run to keep inside Free Edition's daily
# MAGIC compute (one hour takes roughly 45-60 seconds).

# COMMAND ----------

# DBTITLE 1,Parameters
import datetime as dt

dbutils.widgets.dropdown("target", "scratch", ["scratch", "real"], "Tables to write")
dbutils.widgets.text("start_hour", "2026-12-20T15", "First hour (UTC, YYYY-MM-DDTHH)")
dbutils.widgets.text("hours", "1", "Hours from start")
dbutils.widgets.text("max_hours", "48", "Most hours to load in this run")
dbutils.widgets.text("modulus", "100", "Keep 1 event in this many")

TARGET = dbutils.widgets.get("target")
START = dt.datetime.strptime(dbutils.widgets.get("start_hour"), "%Y-%m-%dT%H").replace(
    tzinfo=dt.timezone.utc
)
HOURS = int(dbutils.widgets.get("hours"))
MAX_HOURS = int(dbutils.widgets.get("max_hours"))
MODULUS = int(dbutils.widgets.get("modulus"))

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

# DBTITLE 1,Load the hours
from github_observatory.ingestion import opendigger as od

targets = od.Targets.scratch() if TARGET == "scratch" else od.Targets()
od.create_opendigger_tables(spark, targets)
wanted = od.hours_between(START, HOURS)
done = od.loaded_hours(spark, wanted, targets)
todo = [h for h in wanted if h not in done][:MAX_HOURS]
print(f"{len(wanted)} hours asked, {len(done)} already loaded, loading {len(todo)} into {targets}")

summaries = od.ingest_hours(spark, todo, targets=targets, modulus=MODULUS, skip_loaded=False)
for s in summaries:
    print(s)
failed = [s for s in summaries if s["status"] != "succeeded"]
if TARGET == "real":
    od.create_views(spark)

# COMMAND ----------

# DBTITLE 1,Compare with GH Archive for the same hours
hours_sql = ", ".join(f"TIMESTAMP'{h.strftime('%Y-%m-%d %H:00:00')}'" for h in wanted)
display(spark.sql(f"""
    SELECT o.source_hour,
           o.total_events AS opendigger_events,
           g.total_events AS gharchive_events,
           o.push_events AS opendigger_pushes,
           g.push_events AS gharchive_pushes,
           ROUND(o.push_events / o.total_events, 3) AS opendigger_push_share,
           ROUND(o.bot_events / o.total_events, 3) AS opendigger_bot_share,
           ROUND(g.bot_events / g.total_events, 3) AS gharchive_bot_share,
           o.sample_events, o.seconds,
           ROUND(o.compressed_bytes / 1e6) AS mb_compressed
    FROM {targets.hourly} o
    LEFT JOIN github_observatory.gold.ecosystem_hourly g ON g.event_hour = o.source_hour
    WHERE o.source_hour IN ({hours_sql})
    ORDER BY o.source_hour
"""))

# COMMAND ----------

# DBTITLE 1,Drop scratch tables (scratch runs only; run by hand)
# Uncomment to remove the test tables once you've looked at them.
# if TARGET == "scratch":
#     spark.sql(f"DROP TABLE IF EXISTS {targets.hourly}")
#     spark.sql(f"DROP TABLE IF EXISTS {targets.sample}")

# COMMAND ----------

dbutils.notebook.exit(
    f"loaded {len(summaries) - len(failed)} of {len(todo)} hours into {TARGET}; "
    f"{len(failed)} failed; {len(wanted) - len(done) - len(todo)} still to load"
)
