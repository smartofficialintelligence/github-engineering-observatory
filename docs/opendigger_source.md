# OpenDigger as a second source (from 2026-09-06)

## Why

From about September 2026, GH Archive's hourly files carry a small part of
public GitHub activity. Landed data shows it: push share fell from 92-95% of
events (100k+ pushes an hour) in July and August 2026 to ~25% and ~1.3k an
hour in December, with whole days of zero pushes (Sep 2-4, Oct 15-17,
Nov 28-29, Dec 12). Bronze received those files intact (Dec 12: 97,832 lines
read, parsed and inserted, nothing quarantined), so the loss is upstream.
gharchive.org issue #326 reports the same and has no maintainer reply.

OpenDigger publishes a mirror in the same file format from 2026-09-06
(gharchive.org issue #323), collected by polling all three pages of the
public Events API. Measured on 2026-12-21:

| Hour (UTC)    | GH Archive events | OpenDigger events | GH Archive ids also in OpenDigger |
|---------------|------------------:|------------------:|----------------------------------:|
| 2026-09-12 10 | 75,267            | 404,558           | 90.2%                             |
| 2026-12-11 15 | 3,729             | 760,507           | 90.9%                             |
| 2026-12-12 15 | 4,495             | 753,869           | 90.7%                             |
| 2026-12-20 15 | 4,057             | 749,753           | 91.8%                             |

OpenDigger states it does not guarantee complete coverage, and it lacks
8-10% of the ids GH Archive has. Neither source is complete, so both are kept.

## Shape

One OpenDigger hour is ~430-520 MB gzipped and ~2.4 GB of JSON, about 100
times a GH Archive hour. Loading every event would add an estimated ~10 GB a
day to Bronze on Free Edition. Instead `ingestion/opendigger.py` reads each
hour once over HTTP, without writing the file, and produces:

* `bronze.opendigger_hourly`: full per-hour counts with Gold's column names
  and rules (`[bot]` suffix, Silver quality flags, `PRODUCTION_EVENTS`),
  keyed on the file hour.
* `bronze.opendigger_sample`: events with `crc32(id) % 100 == 0`, in the
  `events_raw` layout plus `source` and `sample_modulus`.
* `bronze.events_both_sources`: GH Archive rows plus OpenDigger sample rows
  not already in GH Archive, one row per event id, tagged by `source`.
* `gold.ecosystem_hourly_by_source`: Gold-shaped hourly counts, one row per
  hour and source.

A single-thread parse of one December hour took 38 seconds in the workspace;
download took 2.5-7 seconds.

## Comparing across the switch

OpenDigger rows carry `era = 'opendigger_mirror'`. Their levels are about
three times GH Archive's 2025 peak, so do not splice levels across sources.
Shares and ratios (push share, bot share, PR merge share) are the comparable
quantities. The 2026-12-20 15:00 hour shows a 28.1% bot share, in line with
2022-2025.

## Running it

* Notebook 13: `target=scratch` loads into `bronze.scratch_opendigger_*` for a
  test; `target=real` loads a range (`start_hour`, `hours`, capped by
  `max_hours`), skipping hours already loaded.
* Notebook 08 loads up to three recent OpenDigger hours per hourly run (widget
  `opendigger`, default `true`). Failures are audited with phase `opendigger`
  in `bronze.ingestion_audit` and retried next run.
