from __future__ import annotations

import datetime as dt

import pytest

from github_observatory.ingestion import backfill_plan as bp

UTC = dt.timezone.utc


def h(day, hour):
    return dt.datetime(2026, 11, day, hour, tzinfo=UTC)


def test_hour_range_inclusive():
    assert bp.hour_range(h(27, 22), h(28, 1)) == [h(27, 22), h(27, 23), h(28, 0), h(28, 1)]
    assert bp.hour_range(h(28, 1), h(27, 1)) == []


def test_chunks_split_on_size_day_and_gaps():
    hours = bp.hour_range(h(27, 15), h(28, 2))
    hours.remove(h(27, 18))
    assert bp.plan_chunks(hours, 4) == [
        (h(27, 15), 3),   # 15-17, stops at the missing 18
        (h(27, 19), 4),   # 19-22
        (h(27, 23), 1),   # day boundary
        (h(28, 0), 3),
    ]


def test_chunks_dedupe_and_sort():
    assert bp.plan_chunks([h(27, 1), h(27, 0), h(27, 0)], 4) == [(h(27, 0), 2)]


def test_chunk_size_must_be_positive():
    with pytest.raises(ValueError):
        bp.plan_chunks([h(27, 0)], 0)
