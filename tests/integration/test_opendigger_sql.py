"""OpenDigger writes against real Delta: hourly upsert, sample MERGE,
re-run idempotency, and the two cross-source views."""

from __future__ import annotations

import datetime as dt
import gzip
import io
import json

import pytest

from conftest import bronze_ingest, gold_metrics, opendigger as od

HOUR = dt.datetime(2026, 12, 20, 15, tzinfo=dt.timezone.utc)


def _event(event_id, event_type="PushEvent", login="alice"):
    return {
        "id": event_id,
        "type": event_type,
        "actor": {"id": int(event_id) % 50, "login": login},
        "repo": {"id": int(event_id) % 7, "name": "o/r"},
        "payload": {"push_id": 1},
        "public": True,
        "created_at": "2026-12-20T15:10:00Z",
    }


def _opener():
    lines = [json.dumps(_event(str(70_000 + i))).encode() for i in range(400)]
    lines.append(json.dumps(_event("99999", login="ci[bot]")).encode())
    body = gzip.compress(b"\n".join(lines) + b"\n")
    return lambda url: io.BytesIO(body)


@pytest.fixture(scope="module")
def loaded(bronze_tables):
    spark = bronze_tables
    gold_metrics.create_gold_tables(spark)
    first = od.ingest_hours(spark, [HOUR], modulus=10, opener=_opener())
    return spark, first


def test_hour_lands_once_with_counts(loaded):
    spark, first = loaded
    assert first[0]["status"] == "succeeded"
    rows = spark.table(od.OPENDIGGER_HOURLY_TABLE).collect()
    assert len(rows) == 1
    row = rows[0].asDict()
    assert row["total_events"] == 401 and row["bot_events"] == 1
    assert row["push_events"] == 401 and row["era"] == "opendigger_mirror"
    assert row["source_hour"] == dt.datetime(2026, 12, 20, 15)


def test_sample_matches_bucket_rule(loaded):
    spark, _ = loaded
    ids = sorted(r["event_id"] for r in spark.table(od.OPENDIGGER_SAMPLE_TABLE).collect())
    expected = sorted(
        str(i) for i in [*range(70_000, 70_400), 99999] if od.in_sample(str(i), 10)
    )
    assert ids == expected
    sources = {r["source"] for r in spark.table(od.OPENDIGGER_SAMPLE_TABLE).collect()}
    assert sources == {"opendigger"}


def test_rerun_skips_loaded_hour_and_force_is_idempotent(loaded):
    spark, _ = loaded
    assert od.ingest_hours(spark, [HOUR], modulus=10, opener=_opener()) == []
    again = od.ingest_hours(spark, [HOUR], modulus=10, opener=_opener(), skip_loaded=False)
    assert again[0]["sample_inserted"] == 0
    assert spark.table(od.OPENDIGGER_HOURLY_TABLE).count() == 1


def test_failed_hour_is_audited(loaded):
    spark, _ = loaded

    def broken(url):
        raise OSError("HTTP Error 404: Not Found")

    later = HOUR + dt.timedelta(hours=1)
    out = od.ingest_hours(spark, [later], opener=broken)
    assert out[0]["status"] == "failed"
    audit = spark.sql(
        f"SELECT status FROM {bronze_ingest.INGESTION_AUDIT_TABLE} "
        "WHERE phase = 'opendigger' AND status = 'failed'"
    ).collect()
    assert audit


def test_views_union_both_sources(loaded):
    spark, _ = loaded
    od.create_views(spark)
    by_source = spark.sql(
        f"SELECT source, total_events FROM {od.GOLD_HOURLY_BY_SOURCE_VIEW} "
        "WHERE source = 'opendigger'"
    ).collect()
    assert [r["total_events"] for r in by_source] == [401]
    both = spark.table(od.EVENTS_BOTH_SOURCES_VIEW)
    assert "source" in both.columns and "also_in_opendigger_sample" in both.columns
    od_rows = both.filter("source = 'opendigger'").count()
    assert od_rows == spark.table(od.OPENDIGGER_SAMPLE_TABLE).count()
