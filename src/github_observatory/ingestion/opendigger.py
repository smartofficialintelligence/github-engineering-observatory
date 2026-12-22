"""OpenDigger source: stream each hour into counts plus a 1-in-N sample.

Why a second source. From about September 2026 GH Archive's own hourly
files carry a small fraction of public events (December 2026 hours hold
~4k events and no PushEvents at all; gharchive.org issue #326). OpenDigger
publishes a mirror in the same file format from 2026-09-06 (issue #323),
collected by polling all three pages of the Events API. On the hours
compared in December 2026 it held ~750k events an hour and 90-92% of the
event ids GH Archive had. OpenDigger states it does not guarantee
complete coverage either, so both sources are kept side by side.

Why counts plus a sample instead of full Bronze rows. One OpenDigger hour
is ~430-520 MB gzipped and ~2.4 GB of JSON. Loading every event would add
an estimated ~10 GB a day to Bronze on Free Edition, and the driver-side
MERGE path takes minutes per hour at that size. Instead each hour is read
once, straight from HTTP, without touching disk:

* ``bronze.opendigger_hourly`` — one row per file hour with the same
  headline counts Gold computes for the stream (total, human, push,
  production, PR and issue lifecycle, bots, distinct actors and repos),
  using the same rules as Silver/Gold (``[bot]`` suffix, quality flags,
  ``PRODUCTION_EVENTS``). Keyed on the file hour, not ``created_at``.
* ``bronze.opendigger_sample`` — events whose id falls in a deterministic
  1-in-N bucket (``crc32(id) % N == 0``), in the Bronze ``events_raw``
  layout plus ``source``. The same bucket rule applied to any other
  source selects the same ids, so samples line up across sources.

Comparability. OpenDigger levels are not comparable with GH Archive at
any date: they sit around three times GH Archive's 2025 peak. Every row
here carries ``era = 'opendigger_mirror'``; compare shares and ratios
across the switch, not raw counts.

Parsing is standard library only; Spark touch-points take a
``SparkSession`` and stay in the ``*_tables``/``write_*``/``ingest_*``
functions, as in ``bronze_ingest``.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import gzip
import json
import logging
import time
import urllib.request
import uuid
import zlib
from typing import IO, Any, Callable, Iterable, Sequence

from github_observatory.common.config import (
    EVENTS_BOTH_SOURCES_VIEW,
    EVENTS_RAW_TABLE,
    GOLD_ECOSYSTEM_HOURLY_TABLE,
    GOLD_HOURLY_BY_SOURCE_VIEW,
    HTTP_USER_AGENT,
    OPENDIGGER_HOURLY_TABLE,
    OPENDIGGER_SAMPLE_TABLE,
    OPENDIGGER_URL_TEMPLATE,
)
from github_observatory.gold.metrics import PRODUCTION_EVENTS
from github_observatory.ingestion import bronze_ingest as bi

logger = logging.getLogger("github_observatory.opendigger")

SOURCE_NAME = "opendigger"
ERA_NAME = "opendigger_mirror"

# First hour the mirror publishes (issue #323).
OPENDIGGER_START_HOUR = dt.datetime(2026, 9, 6, 0, tzinfo=dt.timezone.utc)

# Keep 1 event in this many. 100 gives ~7.5k rows an hour in late 2026,
# close to what GH Archive itself delivers now.
DEFAULT_SAMPLE_MODULUS = 100

DOWNLOAD_TIMEOUT_SECONDS = 600

PHASE_OPENDIGGER = "opendigger"

BOT_LOGIN_SUFFIX = "[bot]"

# Columns of the hourly table, in order. Count names match
# gold.ecosystem_hourly so the by-source view can line them up.
COUNT_COLUMNS = (
    "total_events", "total_events_human",
    "push_events", "push_events_human",
    "production_events",
    "pr_opened", "pr_merged", "pr_closed_no_merge", "pr_reopened",
    "issues_opened", "issues_closed", "issues_reopened",
    "releases_published",
    "bot_events",
    "distinct_actors", "distinct_actors_human",
    "distinct_repos", "distinct_push_repos",
    "pr_events_total", "issues_events_total",
    "pr_review_comments", "commit_comments",
)

HOURLY_DDL = (
    "source_hour TIMESTAMP, source STRING, source_file STRING, era STRING, "
    + ", ".join(f"{c} BIGINT" for c in COUNT_COLUMNS) + ", "
    "lines_read BIGINT, flagged_events BIGINT, quarantined BIGINT, "
    "event_type_counts_json STRING, "
    "sample_modulus INT, sample_events BIGINT, "
    "compressed_bytes BIGINT, uncompressed_bytes BIGINT, seconds DOUBLE, "
    "run_id STRING, built_at TIMESTAMP"
)

SAMPLE_DDL = bi.EVENTS_RAW_DDL + ", source STRING, sample_modulus INT"


def opendigger_url(hour_dt: dt.datetime) -> str:
    """Mirror URL for an hour. The hour segment is unpadded, as on GH Archive."""
    return OPENDIGGER_URL_TEMPLATE.format(
        date=hour_dt.strftime("%Y-%m-%d"), hour=hour_dt.hour
    )


def opendigger_filename(hour_dt: dt.datetime) -> str:
    return f"{hour_dt.strftime('%Y-%m-%d')}-{hour_dt.hour}.json.gz"


def in_sample(event_id: str, modulus: int = DEFAULT_SAMPLE_MODULUS) -> bool:
    """Deterministic 1-in-``modulus`` bucket on the event id."""
    if modulus <= 1:
        return True
    return zlib.crc32(event_id.encode("utf-8")) % modulus == 0


def _is_production(event_type: str | None, action: str | None) -> bool:
    if event_type not in PRODUCTION_EVENTS:
        return False
    actions = PRODUCTION_EVENTS[event_type]
    return actions is None or action in actions


def _parse_created_at(value: Any) -> bool:
    if not isinstance(value, str) or not value:
        return False
    try:
        dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


@dataclasses.dataclass
class HourAccumulator:
    """Counts for one hour file, using the Silver/Gold rules.

    Events Silver would flag (non-public, no repo id, unparseable
    created_at) are counted in ``flagged_events`` and excluded from the
    headline counts, as Gold excludes ``quality_flag IS NOT NULL``.
    """

    counts: dict[str, int] = dataclasses.field(
        default_factory=lambda: {c: 0 for c in COUNT_COLUMNS
                                 if not c.startswith("distinct_")}
    )
    event_types: dict[str, int] = dataclasses.field(default_factory=dict)
    flagged_events: int = 0
    _actors: set = dataclasses.field(default_factory=set)
    _actors_human: set = dataclasses.field(default_factory=set)
    _repos: set = dataclasses.field(default_factory=set)
    _push_repos: set = dataclasses.field(default_factory=set)

    def add(self, event: dict[str, Any]) -> None:
        event_type = event.get("type") if isinstance(event.get("type"), str) else None
        self.event_types[event_type or "null"] = self.event_types.get(event_type or "null", 0) + 1

        repo = event.get("repo") if isinstance(event.get("repo"), dict) else {}
        repo_id = repo.get("id")
        if (
            event.get("public") is False
            or repo_id is None
            or not _parse_created_at(event.get("created_at"))
        ):
            self.flagged_events += 1
            return

        actor = event.get("actor") if isinstance(event.get("actor"), dict) else {}
        login = actor.get("login")
        is_bot = isinstance(login, str) and login.endswith(BOT_LOGIN_SUFFIX)
        actor_id = actor.get("id")
        payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
        action = payload.get("action") if isinstance(payload.get("action"), str) else None

        c = self.counts
        c["total_events"] += 1
        if is_bot:
            c["bot_events"] += 1
        else:
            c["total_events_human"] += 1
        if event_type == "PushEvent":
            c["push_events"] += 1
            if not is_bot:
                c["push_events_human"] += 1
            self._push_repos.add(repo_id)
        if _is_production(event_type, action):
            c["production_events"] += 1
        if event_type == "PullRequestEvent":
            c["pr_events_total"] += 1
            key = {"opened": "pr_opened", "merged": "pr_merged",
                   "closed": "pr_closed_no_merge", "reopened": "pr_reopened"}.get(action)
            if key:
                c[key] += 1
        elif event_type == "IssuesEvent":
            c["issues_events_total"] += 1
            key = {"opened": "issues_opened", "closed": "issues_closed",
                   "reopened": "issues_reopened"}.get(action)
            if key:
                c[key] += 1
        elif event_type == "ReleaseEvent" and action == "published":
            c["releases_published"] += 1
        elif event_type == "PullRequestReviewCommentEvent":
            c["pr_review_comments"] += 1
        elif event_type == "CommitCommentEvent":
            c["commit_comments"] += 1

        if actor_id is not None:
            self._actors.add(actor_id)
            if not is_bot:
                self._actors_human.add(actor_id)
        self._repos.add(repo_id)

    def row(self) -> dict[str, int]:
        out = dict(self.counts)
        out["distinct_actors"] = len(self._actors)
        out["distinct_actors_human"] = len(self._actors_human)
        out["distinct_repos"] = len(self._repos)
        out["distinct_push_repos"] = len(self._push_repos)
        return {c: out[c] for c in COUNT_COLUMNS}


@dataclasses.dataclass
class HourResult:
    """Everything one streamed hour produced."""

    hour: dt.datetime
    source_file: str
    hourly_row: dict[str, Any]
    sample_rows: list[dict[str, Any]]
    quarantine_rows: list[dict[str, Any]]


class _CountingReader:
    """Wrap a binary stream and count the bytes read through it."""

    def __init__(self, raw: IO[bytes]):
        self._raw = raw
        self.bytes_read = 0

    def read(self, size: int = -1) -> bytes:
        data = self._raw.read(size)
        self.bytes_read += len(data)
        return data

    def readable(self) -> bool:  # gzip.GzipFile checks this
        return True


def _event_id_or_none(line: bytes) -> tuple[dict[str, Any], str] | None:
    """Decode a line once. Returns (event, id) when it meets the Bronze
    contract (a JSON object with a usable id), else None."""
    try:
        event = json.loads(line)
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(event, dict):
        return None
    event_id = event.get("id")
    if isinstance(event_id, int) and not isinstance(event_id, bool):
        event_id = str(event_id)
    if not isinstance(event_id, str) or not event_id.strip():
        return None
    return event, event_id


def _default_opener(url: str) -> IO[bytes]:
    req = urllib.request.Request(url, headers={"User-Agent": HTTP_USER_AGENT})
    return urllib.request.urlopen(req, timeout=DOWNLOAD_TIMEOUT_SECONDS)


def stream_hour(
    hour_dt: dt.datetime,
    *,
    modulus: int = DEFAULT_SAMPLE_MODULUS,
    opener: Callable[[str], IO[bytes]] = _default_opener,
    run_id: str | None = None,
) -> HourResult:
    """Read one OpenDigger hour from HTTP and return counts plus the sample.

    Nothing is written to disk. Lines that fail the Bronze contract go
    to ``quarantine_rows`` (same rules as ``bronze_ingest.parse_raw_line``).
    """
    run_id = run_id or uuid.uuid4().hex
    source_file = opendigger_filename(hour_dt)
    hour_iso = hour_dt.isoformat()
    acc = HourAccumulator()
    sample: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    seen_sample_ids: set[str] = set()
    lines_read = 0
    uncompressed = 0
    started = time.monotonic()

    with opener(opendigger_url(hour_dt)) as resp:
        counter = _CountingReader(resp)
        with gzip.GzipFile(fileobj=counter) as fh:
            for line_no, line in enumerate(fh, start=1):
                uncompressed += len(line)
                line = line.strip()
                if not line:
                    continue
                lines_read += 1
                event_id = _event_id_or_none(line)
                if event_id is None:
                    # Bad line: let the Bronze contract name the reason.
                    parsed = bi.parse_raw_line(line, line_no, source_file, hour_iso)
                    if parsed.quarantine is not None:
                        quarantine.append(parsed.quarantine)
                    continue
                event, event_id = event_id
                acc.add(event)
                if in_sample(event_id, modulus) and event_id not in seen_sample_ids:
                    # Only the sampled ~1% pay for building a Bronze row.
                    parsed = bi.parse_raw_line(line, line_no, source_file, hour_iso)
                    assert parsed.row is not None
                    seen_sample_ids.add(event_id)
                    sample.append(parsed.row | {"source": SOURCE_NAME,
                                                "sample_modulus": modulus})
        compressed = counter.bytes_read

    hourly = {
        "source_hour": hour_iso,
        "source": SOURCE_NAME,
        "source_file": source_file,
        "era": ERA_NAME,
        **acc.row(),
        "lines_read": lines_read,
        "flagged_events": acc.flagged_events,
        "quarantined": len(quarantine),
        "event_type_counts_json": json.dumps(dict(sorted(acc.event_types.items()))),
        "sample_modulus": modulus,
        "sample_events": len(sample),
        "compressed_bytes": compressed,
        "uncompressed_bytes": uncompressed,
        "seconds": round(time.monotonic() - started, 1),
        "run_id": run_id,
    }
    return HourResult(hour_dt, source_file, hourly, sample, quarantine)


# -- hours to load ---------------------------------------------------------------


def hours_between(start: dt.datetime, count: int) -> list[dt.datetime]:
    """``count`` consecutive hours from ``start`` (UTC, on the hour),
    never earlier than the mirror's first hour."""
    start = start.astimezone(dt.timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = max(start, OPENDIGGER_START_HOUR)
    return [start + dt.timedelta(hours=i) for i in range(max(count, 0))]


# -- Delta persistence (call from Databricks) ------------------------------------

_HOURLY_COLUMNS = (
    ("source_hour", "STRING"), ("source", "STRING"), ("source_file", "STRING"),
    ("era", "STRING"),
    *((c, "BIGINT") for c in COUNT_COLUMNS),
    ("lines_read", "BIGINT"), ("flagged_events", "BIGINT"), ("quarantined", "BIGINT"),
    ("event_type_counts_json", "STRING"),
    ("sample_modulus", "INT"), ("sample_events", "BIGINT"),
    ("compressed_bytes", "BIGINT"), ("uncompressed_bytes", "BIGINT"),
    ("seconds", "DOUBLE"), ("run_id", "STRING"),
)

_SAMPLE_COLUMNS = bi._EVENTS_RAW_STAGE_COLUMNS + ("source", "sample_modulus")
_SAMPLE_STAGE_DDL = bi._EVENTS_RAW_STAGE_DDL + ", source STRING, sample_modulus INT"


@dataclasses.dataclass(frozen=True)
class Targets:
    """Table names to write. Defaults are the real tables; a test run
    passes scratch names so nothing real changes."""

    hourly: str = OPENDIGGER_HOURLY_TABLE
    sample: str = OPENDIGGER_SAMPLE_TABLE

    @classmethod
    def scratch(cls, prefix: str = "scratch_") -> "Targets":
        def swap(name: str) -> str:
            schema, table = name.rsplit(".", 1)
            return f"{schema}.{prefix}{table}"
        return cls(hourly=swap(OPENDIGGER_HOURLY_TABLE), sample=swap(OPENDIGGER_SAMPLE_TABLE))


def create_opendigger_tables(spark: Any, targets: Targets = Targets()) -> None:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {targets.hourly} ({HOURLY_DDL}) USING DELTA")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {targets.sample} ({SAMPLE_DDL}) "
        "USING DELTA PARTITIONED BY (source_date)"
    )


def hourly_merge_sql(view: str, table: str = OPENDIGGER_HOURLY_TABLE) -> str:
    cols = [name for name, _ in _HOURLY_COLUMNS if name != "source_hour"]
    select = ", ".join(cols)
    return f"""
MERGE INTO {table} AS t
USING (
    SELECT CAST(source_hour AS TIMESTAMP) AS source_hour, {select},
           current_timestamp() AS built_at
    FROM {view}
) AS s
ON t.source_hour = s.source_hour AND t.source = s.source
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


def sample_merge_sql_template(table: str = OPENDIGGER_SAMPLE_TABLE) -> str:
    """MERGE template for ``bronze_ingest._stage_and_merge`` ({view}, {run_id})."""
    return f"""
MERGE INTO {table} AS t
USING (
    SELECT event_id, event_type, public, created_at,
           actor_json, repo_json, org_json, payload_json,
           source_file, source_line,
           CAST(source_hour AS TIMESTAMP) AS source_hour,
           CAST(CAST(source_hour AS TIMESTAMP) AS DATE) AS source_date,
           '{{run_id}}' AS ingest_run_id,
           current_timestamp() AS ingested_at,
           source, sample_modulus
    FROM {{view}}
) AS s
ON t.event_id = s.event_id
WHEN NOT MATCHED THEN INSERT *
"""


def write_hour(spark: Any, result: HourResult, targets: Targets = Targets()) -> int:
    """Upsert one hour's sample, then its counts. Returns sample rows inserted.

    The hourly row is what ``loaded_hours`` treats as "this hour is done",
    so it is written last: if a sample MERGE fails or the run stops
    part-way, the hour has no hourly row and is retried next run (the
    sample MERGE is keyed on event id, so the retry is safe).
    """
    inserted = 0
    run_id = result.hourly_row["run_id"]
    for chunk in bi._chunks(result.sample_rows, bi.MERGE_CHUNK_ROWS):
        metrics = bi._stage_and_merge(
            spark, chunk, _SAMPLE_COLUMNS, _SAMPLE_STAGE_DDL, run_id,
            sample_merge_sql_template(targets.sample),
        )
        inserted += metrics.get("num_inserted_rows", 0)

    hourly_ddl = ", ".join(f"{n} {t}" for n, t in _HOURLY_COLUMNS)
    data = [tuple(result.hourly_row[n] for n, _ in _HOURLY_COLUMNS)]
    df = spark.createDataFrame(data, schema=hourly_ddl)
    view = f"_od_hourly_{uuid.uuid4().hex}"
    df.createOrReplaceTempView(view)
    try:
        spark.sql(hourly_merge_sql(view, targets.hourly))
    finally:
        spark.catalog.dropTempView(view)
    return inserted


def loaded_hours_sql(hours: Sequence[dt.datetime], table: str = OPENDIGGER_HOURLY_TABLE) -> str:
    stamps = ", ".join(f"TIMESTAMP'{h.strftime('%Y-%m-%d %H:00:00')}'" for h in hours)
    return f"SELECT source_hour FROM {table} WHERE source = '{SOURCE_NAME}' AND source_hour IN ({stamps})"


def loaded_hours(spark: Any, hours: Sequence[dt.datetime], targets: Targets = Targets()) -> set[dt.datetime]:
    if not hours:
        return set()
    rows = spark.sql(loaded_hours_sql(hours, targets.hourly)).collect()
    return {r["source_hour"].replace(tzinfo=dt.timezone.utc) for r in rows}


def ingest_hours(
    spark: Any,
    hours: Iterable[dt.datetime],
    *,
    targets: Targets = Targets(),
    modulus: int = DEFAULT_SAMPLE_MODULUS,
    skip_loaded: bool = True,
    opener: Callable[[str], IO[bytes]] = _default_opener,
) -> list[dict[str, Any]]:
    """Stream and write each hour, auditing every attempt.

    A failed hour (e.g. 404 at the publication edge) is recorded in
    ``bronze.ingestion_audit`` with phase ``opendigger`` and does not stop
    the rest. Returns one summary dict per hour attempted.
    """
    hours = sorted(set(hours))
    create_opendigger_tables(spark, targets)
    if skip_loaded:
        done = loaded_hours(spark, hours, targets)
        hours = [h for h in hours if h not in done]
    run_id = uuid.uuid4().hex
    summaries: list[dict[str, Any]] = []
    audit_rows: list[dict[str, Any]] = []
    for hour in hours:
        started_at = bi._utcnow_iso()
        base = {
            "run_id": run_id,
            "phase": PHASE_OPENDIGGER,
            "source_file": f"{SOURCE_NAME}/{opendigger_filename(hour)}",
            "source_hour": hour.isoformat(),
            "source_url": opendigger_url(hour),
            "started_at": started_at,
        }
        try:
            result = stream_hour(hour, modulus=modulus, opener=opener, run_id=run_id)
            inserted = write_hour(spark, result, targets)
        except Exception as exc:
            logger.exception("opendigger hour %s failed", hour)
            audit_rows.append(base | {
                "completed_at": bi._utcnow_iso(),
                "status": bi.STATUS_FAILED,
                "error_message": f"{type(exc).__name__}: {exc}"[:1000],
            })
            summaries.append({"hour": hour.isoformat(), "status": bi.STATUS_FAILED,
                              "error": f"{type(exc).__name__}: {exc}"[:200]})
            continue
        row = result.hourly_row
        audit_rows.append(base | {
            "completed_at": bi._utcnow_iso(),
            "status": bi.STATUS_SUCCEEDED,
            "bytes_downloaded": row["compressed_bytes"],
            "uncompressed_bytes": row["uncompressed_bytes"],
            "line_count": row["lines_read"],
            "lines_read": row["lines_read"],
            "events_parsed": row["lines_read"] - row["quarantined"],
            "rows_staged": row["sample_events"],
            "rows_inserted": inserted,
            "quarantined": row["quarantined"],
        })
        summaries.append({
            "hour": hour.isoformat(), "status": bi.STATUS_SUCCEEDED,
            "total_events": row["total_events"], "push_events": row["push_events"],
            "bot_share": round(row["bot_events"] / row["total_events"], 3) if row["total_events"] else None,
            "sample_inserted": inserted, "seconds": row["seconds"],
        })
    bi.write_audit_rows(spark, audit_rows)
    return summaries


# -- views across both sources ---------------------------------------------------


def events_both_sources_view_sql(sample_table: str = OPENDIGGER_SAMPLE_TABLE) -> str:
    """Bronze events from both sources, one row per event id.

    GH Archive rows win when both have an id; ``also_in_opendigger_sample``
    marks those. Not for counting levels: GH Archive is complete for what
    it collected, OpenDigger is a 1-in-N sample here.
    """
    return f"""
CREATE OR REPLACE VIEW {EVENTS_BOTH_SOURCES_VIEW} AS
SELECT g.*, 'gharchive' AS source, 1 AS sample_modulus,
       s.event_id IS NOT NULL AS also_in_opendigger_sample
FROM {EVENTS_RAW_TABLE} g
LEFT JOIN (SELECT event_id FROM {sample_table}) s USING (event_id)
UNION ALL
SELECT o.event_id, o.event_type, o.public, o.created_at,
       o.actor_json, o.repo_json, o.org_json, o.payload_json,
       o.source_file, o.source_line, o.source_hour, o.source_date,
       o.ingest_run_id, o.ingested_at,
       o.source, o.sample_modulus, FALSE AS also_in_opendigger_sample
FROM {sample_table} o
LEFT ANTI JOIN {EVENTS_RAW_TABLE} g ON g.event_id = o.event_id
"""


def hourly_by_source_view_sql(hourly_table: str = OPENDIGGER_HOURLY_TABLE) -> str:
    """Gold-shaped hourly counts with one row per (hour, source).

    GH Archive rows come from ``gold.ecosystem_hourly`` (source 'stream' or
    'bigquery'); OpenDigger rows from the hourly table. Chart them as
    separate series. Shares (push share, bot share) are comparable across
    sources; raw levels are not.
    """
    cols = ", ".join(COUNT_COLUMNS)
    return f"""
CREATE OR REPLACE VIEW {GOLD_HOURLY_BY_SOURCE_VIEW} AS
SELECT event_hour, source, era, {cols}
FROM {GOLD_ECOSYSTEM_HOURLY_TABLE}
UNION ALL
SELECT source_hour AS event_hour, source, era, {cols}
FROM {hourly_table}
"""


def create_views(spark: Any, targets: Targets = Targets()) -> None:
    """Create the two cross-source views. Real tables only: the view
    names are fixed, so a scratch run must not replace them."""
    if targets != Targets():
        raise ValueError("views are only created over the real tables")
    spark.sql(events_both_sources_view_sql(targets.sample))
    spark.sql(hourly_by_source_view_sql(targets.hourly))
