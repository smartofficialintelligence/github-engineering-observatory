"""Plan a gap backfill as small runs of notebook 05.

Free Edition's driver runs out of heap when one run ingests many hour
files (a 24-hour run died after four files on 2026-10-16), so a long gap
is loaded as many short runs. Each run covers contiguous hours on one
UTC day, so the Silver/Gold rebuild per day happens once, after the
day's last run.
"""

from __future__ import annotations

import datetime as dt
from typing import Iterable

DEFAULT_CHUNK_HOURS = 4


def hour_range(start: dt.datetime, end: dt.datetime) -> list[dt.datetime]:
    """Every whole hour from ``start`` to ``end``, both included."""
    if end < start:
        return []
    count = int((end - start).total_seconds() // 3600) + 1
    return [start + dt.timedelta(hours=i) for i in range(count)]


def plan_chunks(
    hours: Iterable[dt.datetime], chunk_hours: int = DEFAULT_CHUNK_HOURS
) -> list[tuple[dt.datetime, int]]:
    """Group hours into (start, count) runs: contiguous, same UTC day,
    at most ``chunk_hours`` long, in time order."""
    if chunk_hours < 1:
        raise ValueError("chunk_hours must be at least 1")
    chunks: list[tuple[dt.datetime, int]] = []
    for hour in sorted(set(hours)):
        if chunks:
            start, count = chunks[-1]
            contiguous = start + dt.timedelta(hours=count) == hour
            if contiguous and count < chunk_hours and start.date() == hour.date():
                chunks[-1] = (start, count + 1)
                continue
        chunks.append((hour, 1))
    return chunks
