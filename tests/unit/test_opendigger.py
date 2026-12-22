"""Unit tests for the OpenDigger streaming source. No Spark, no network:
hours are served from in-memory gzip bytes through a fake opener."""

from __future__ import annotations

import datetime as dt
import gzip
import io
import json

import pytest

from github_observatory.ingestion import opendigger as od

HOUR = dt.datetime(2026, 12, 20, 15, tzinfo=dt.timezone.utc)


def event(event_id, event_type="PushEvent", login="alice", actor_id=1, repo_id=2,
          action=None, **overrides):
    payload = {"action": action} if action else {"push_id": 9}
    e = {
        "id": event_id,
        "type": event_type,
        "actor": {"id": actor_id, "login": login},
        "repo": {"id": repo_id, "name": "o/r"},
        "payload": payload,
        "public": True,
        "created_at": "2026-12-20T15:00:01Z",
    }
    e.update(overrides)
    return e


def opener_for(lines: list[bytes], seen: list[str] | None = None):
    body = gzip.compress(b"\n".join(lines) + b"\n")

    def opener(url):
        if seen is not None:
            seen.append(url)
        return io.BytesIO(body)

    return opener


def enc(e) -> bytes:
    return json.dumps(e).encode()


# -- URLs, names, sampling --------------------------------------------------------


def test_url_and_filename_use_unpadded_hour():
    h = dt.datetime(2026, 9, 6, 3, tzinfo=dt.timezone.utc)
    assert od.opendigger_url(h) == "https://gharchive.open-digger.cn/2026-09-06-3.json.gz"
    assert od.opendigger_filename(h) == "2026-09-06-3.json.gz"


def test_sample_is_deterministic_and_near_rate():
    ids = [str(40_000_000_000 + i) for i in range(20_000)]
    picked = [i for i in ids if od.in_sample(i, 100)]
    assert picked == [i for i in ids if od.in_sample(i, 100)]
    assert 140 <= len(picked) <= 260  # ~1% of 20k
    assert all(od.in_sample(i, 1) for i in ids[:10])


def test_hours_between_clamps_to_mirror_start():
    hours = od.hours_between(dt.datetime(2026, 9, 5, 22, tzinfo=dt.timezone.utc), 3)
    assert hours[0] == od.OPENDIGGER_START_HOUR
    assert len(hours) == 3 and hours[-1] - hours[0] == dt.timedelta(hours=2)
    assert od.hours_between(HOUR, 0) == []


# -- counting rules -----------------------------------------------------------------


def test_accumulator_matches_gold_rules():
    acc = od.HourAccumulator()
    acc.add(event("1", "PushEvent", login="alice", actor_id=1, repo_id=10))
    acc.add(event("2", "PushEvent", login="dependabot[bot]", actor_id=2, repo_id=11))
    acc.add(event("3", "PullRequestEvent", action="opened", actor_id=1, repo_id=10))
    acc.add(event("4", "PullRequestEvent", action="merged", actor_id=3, repo_id=12))
    acc.add(event("5", "PullRequestEvent", action="closed", actor_id=3, repo_id=12))
    acc.add(event("6", "IssuesEvent", action="opened", actor_id=4, repo_id=13))
    acc.add(event("7", "IssuesEvent", action="labeled", actor_id=4, repo_id=13))
    acc.add(event("8", "ReleaseEvent", action="published", actor_id=5, repo_id=14))
    acc.add(event("9", "WatchEvent", action="started", actor_id=6, repo_id=15))
    # flagged like Silver: excluded from headline counts
    acc.add(event("10", "PushEvent", public=False))
    acc.add(event("11", "PushEvent", repo={"name": "no-id"}))
    acc.add(event("12", "PushEvent", created_at="not a time"))

    row = acc.row()
    assert row["total_events"] == 9
    assert row["bot_events"] == 1 and row["total_events_human"] == 8
    assert row["push_events"] == 2 and row["push_events_human"] == 1
    assert row["pr_opened"] == 1 and row["pr_merged"] == 1 and row["pr_closed_no_merge"] == 1
    assert row["pr_events_total"] == 3
    assert row["issues_opened"] == 1 and row["issues_events_total"] == 2
    assert row["releases_published"] == 1
    # push (2) + PR opened/merged/closed (3) + issue opened (1) + release (1)
    assert row["production_events"] == 7
    assert row["distinct_actors"] == 6 and row["distinct_actors_human"] == 5
    assert row["distinct_repos"] == 6 and row["distinct_push_repos"] == 2
    assert acc.flagged_events == 3
    assert list(row) == list(od.COUNT_COLUMNS)


# -- streaming one hour ---------------------------------------------------------------


def test_stream_hour_counts_samples_and_quarantines():
    ids = [str(50_000_000_000 + i) for i in range(3_000)]
    lines = [enc(event(i)) for i in ids]
    lines += [b"{not json", b"[1, 2]", enc({"type": "PushEvent"}), b""]
    seen: list[str] = []
    result = od.stream_hour(HOUR, modulus=100, opener=opener_for(lines, seen))

    assert seen == ["https://gharchive.open-digger.cn/2026-12-20-15.json.gz"]
    row = result.hourly_row
    assert row["total_events"] == 3_000 and row["push_events"] == 3_000
    assert row["lines_read"] == 3_003
    assert row["quarantined"] == 3
    assert {q["reason"] for q in result.quarantine_rows} == {
        "malformed_json", "not_json_object", "missing_event_id"}
    expected = sorted(i for i in ids if od.in_sample(i, 100))
    assert sorted(r["event_id"] for r in result.sample_rows) == expected
    assert row["sample_events"] == len(expected)
    sample = result.sample_rows[0]
    assert sample["source"] == "opendigger" and sample["sample_modulus"] == 100
    assert sample["source_file"] == "2026-12-20-15.json.gz"
    assert json.loads(sample["actor_json"])["login"] == "alice"
    assert row["era"] == "opendigger_mirror"
    assert json.loads(row["event_type_counts_json"]) == {"PushEvent": 3_000}
    assert row["compressed_bytes"] > 0 and row["uncompressed_bytes"] > row["compressed_bytes"] / 50


def test_stream_hour_dedupes_sample_ids_within_file():
    e = event("100")
    modulus = 1  # everything sampled
    result = od.stream_hour(HOUR, modulus=modulus, opener=opener_for([enc(e), enc(e)]))
    assert len(result.sample_rows) == 1
    assert result.hourly_row["total_events"] == 2  # counts follow the file as delivered


def test_hourly_row_has_every_column_the_table_stages():
    result = od.stream_hour(HOUR, opener=opener_for([enc(event("1"))]))
    for name, _ in od._HOURLY_COLUMNS:
        assert name in result.hourly_row, name


# -- SQL --------------------------------------------------------------------------------


def test_scratch_targets_keep_real_tables_untouched():
    scratch = od.Targets.scratch()
    assert scratch.hourly.endswith(".scratch_opendigger_hourly")
    assert scratch.sample.endswith(".scratch_opendigger_sample")
    assert "scratch_" in od.hourly_merge_sql("v", scratch.hourly)
    assert "scratch_" in od.sample_merge_sql_template(scratch.sample)


def test_views_refuse_scratch_targets():
    with pytest.raises(ValueError):
        od.create_views(object(), od.Targets.scratch())


def test_sample_merge_template_formats_like_bronze():
    sql = od.sample_merge_sql_template().format(view="stage", run_id="r1")
    assert "MERGE INTO github_observatory.bronze.opendigger_sample" in sql
    assert "FROM stage" in sql and "'r1' AS ingest_run_id" in sql
    assert "ON t.event_id = s.event_id" in sql


def test_loaded_hours_sql_lists_hours():
    sql = od.loaded_hours_sql([HOUR])
    assert "TIMESTAMP'2026-12-20 15:00:00'" in sql and "source = 'opendigger'" in sql


def test_views_name_both_sources():
    both = od.events_both_sources_view_sql()
    assert "events_both_sources" in both and "LEFT ANTI JOIN" in both
    by_source = od.hourly_by_source_view_sql()
    assert "gold.ecosystem_hourly" in by_source and "opendigger_hourly" in by_source
    for col in od.COUNT_COLUMNS:
        assert col in by_source
