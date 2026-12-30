# transit-lakehouse

[![CI](https://github.com/pranay-obla/transit-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/pranay-obla/transit-lakehouse/actions/workflows/ci.yml)
[![Live demo](https://img.shields.io/badge/live%20demo-transit--lakehouse.vercel.app-003da5)](https://transit-lakehouse.vercel.app/)
[![License: MIT](https://img.shields.io/badge/license-MIT-00843d)](LICENSE)

A streaming lakehouse over live MBTA GTFS-realtime data, where each
correctness claim comes with a command you can run to check it. The
claims cover idempotent backfill, late-arrival capture, Type 2 schedule
dimensions, in-place schema evolution, quality gates that quarantine a
bad batch and keep running, and a compaction benchmark with its numbers.

The pipeline runs Go producer → Redpanda → Spark Structured Streaming →
Apache Iceberg on MinIO (Nessie REST catalog) → dbt over Trino →
Streamlit, with OpenLineage sending lineage to Marquez and one pipeline
definition shared by Dagster and Airflow.

Live: [the write-up](https://transit-lakehouse.vercel.app/) and [the dashboard](https://transit-lakehouse.vercel.app/dashboard).
The dashboard runs in your browser, so the first visit takes a few
seconds to start Python.

Every number in this README came from running the code in this repo
against the live feed.

![architecture](docs/architecture.svg)

The [single-page write-up](https://transit-lakehouse.vercel.app/) (source in
[`site/`](site/index.html)) makes the same claims with the proof output
inline, plus an on-time-performance chart of every route with 100+
observed arrivals. Next to it is the [dashboard itself](https://transit-lakehouse.vercel.app/dashboard),
which runs in the browser with no server and no containers:
[stlite](https://github.com/whitphx/stlite) compiles CPython to
WebAssembly and runs `serving/dashboard.py` unmodified, with DuckDB
reading the committed Parquet. Both pages deploy as static files:

```bash
bash scripts/build_site.sh
python3 -m http.server -d build 8000     # then open localhost:8000
```

`vercel.json` points Vercel at the same script, so the write-up and the
dashboard ship as one deployment on one domain.

## Contents

- [Run it](#run-it) · [Stack and versions](#stack-and-versions) · [How a record moves through it](#how-a-record-moves-through-it) · [Tables](#tables)
- [Why MBTA](#why-mbta-and-not-la-metro) · [What the data looks like](#what-the-data-looks-like)
- [The seven hard parts](#the-seven-hard-parts) · [Gold marts](#gold-marts) · [What checking the output caught](#what-checking-the-output-caught)
- [Serving](#serving-without-the-stack) · [The Go producer](#the-producer-rewritten-in-go) · [Orchestration](#orchestration) · [Lineage](#lineage)
- [Tests and CI](#tests-and-ci) · [Deployment](#deployment) · [Configuration](#configuration) · [Troubleshooting](#troubleshooting)
- [Things I'd defend in an interview](#things-id-defend-in-an-interview) · [Layout](#layout) · [Make targets](#make-targets) · [Known limits](#known-limits)

## Run it

```bash
git clone https://github.com/pranay-obla/transit-lakehouse.git && cd transit-lakehouse
cp .env.example .env
make up          # core stack + Iceberg tables
make seed        # 3 real static GTFS releases as SCD2 dimensions
make stream      # producer + bronze + silver
```

Then run `make dbt` and open http://localhost:8501.

To see only the dashboard, you can skip all of that. It also runs on four
pip packages with no Docker, reading the 616 KB Parquet snapshot
committed to this repo:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
streamlit run streamlit_app.py
```

Use the venv. A `streamlit` already on your `PATH` may be an old launcher
pointing at a Python that no longer exists, and a global install may be
missing `duckdb`. Both fail in ways that look like bugs in this repo
when the problem is the environment.

`make doctor` runs first and checks what usually goes wrong: Docker's
memory allocation, free disk, port conflicts, and whether the repo sits
in an iCloud or Dropbox folder, where sync churn eats Spark checkpoints.

| service | url | notes |
|---|---|---|
| dashboard | http://localhost:8501 | |
| Trino | http://localhost:8080 | |
| MinIO console | http://localhost:9001 | `admin` / `password` |
| Nessie | http://localhost:19120 | |
| Redpanda console | http://localhost:8090 | `make up-ui` |
| Marquez | http://localhost:3000 | `make up-lineage` |
| Dagster | http://localhost:3070 | `make up-orchestration` |
| Airflow | http://localhost:8081 | `make up-airflow`, `admin`/`admin` |

The default profile is budgeted at 6.8 GiB so it fits Docker Desktop's
default allocation. The optional profiles do not all fit at once on a
7.7 GiB allocation, so bring them up one at a time or raise Docker's
memory in Settings → Resources.

## Stack and versions

Every version is pinned: images in `.env.example`, libraries in
`requirements/*.txt` and `producer/go.mod`.

| layer | tool | version |
|---|---|---|
| ingest | Go producer ([franz-go](https://github.com/twmb/franz-go) 1.22.5, MobilityData GTFS-RT bindings 1.1.0) | Go 1.27.5 |
| log | Redpanda (Kafka API), 6 partitions per topic, 24 h / 2 GiB retention | v25.3.17 |
| processing | Spark Structured Streaming, `local[*]` | 3.5.9, Scala 2.12 |
| table format | Apache Iceberg, format v2, merge-on-read for silver | 1.11.0 |
| catalog | Nessie, through the Iceberg REST protocol | 0.104.3 |
| object store | MinIO | RELEASE.2025-09-07T16-13-09Z |
| query engine | Trino | 483 |
| transform | dbt-core with dbt-trino | 1.12.3 / 1.10.3 |
| quality | `quality/gate.py`, plus a declarative Soda Core suite | Soda 3.5.6 |
| orchestration | Dagster and Airflow, generated from one step list | 1.9.9 / 2.10.4 |
| lineage | OpenLineage on Spark, collected by Marquez | Marquez 0.51.1 |
| serving | Streamlit over Trino, or DuckDB over a Parquet export | Streamlit 1.67.0, DuckDB 1.5.6 |
| in-browser dashboard | stlite (Streamlit on Pyodide) | 0.85.1 (Pyodide 0.27.6) |
| hosting | Vercel, static files only | |

## How a record moves through it

1. Producer (`producer/`, Go). Polls `VehiclePositions.pb` every 20 s and
   `TripUpdates.pb` every 60 s with a conditional GET, decodes the
   protobuf, and publishes one JSON envelope per entity to
   `gtfsrt.vehicle_positions` or `gtfsrt.trip_updates`. The key is the
   vehicle id (or trip id), so one vehicle's events stay ordered on one
   partition. It does not deduplicate.
2. Bronze (`streaming/bronze_ingest.py`). Appends every envelope verbatim
   to `bronze.*_raw`, stamped with its Kafka partition and offset,
   partitioned by `hours(ingest_ts)`.
3. Quality gate (`quality/gate.py`). Scores each bronze batch and either
   promotes it or writes it whole to `silver.quarantine`.
4. Silver (`streaming/silver_dedup_join.py`). Runs a `MERGE` on
   `(vehicle_id, event_timestamp)`, records late arrivals in
   `silver.late_events`, flags GPS teleports, and joins each event to the
   route, stop and trip definitions in force on its own service date.
5. Gold (`dbt/`). On-time performance, headways, bunching and dwell
   times, built over Trino and tested on every run.
6. Serving (`serving/`). Streamlit reads gold back through Trino, or
   through DuckDB over a committed Parquet export.

Here is what the producer writes for one real vehicle from the captured
feed (raw bytes shortened):

```json
{
  "schema_version": 1,
  "feed": "vehicle_positions",
  "agency": "MBTA",
  "ingest_ts": 1700000000000,
  "feed_timestamp": 1787895024,
  "raw_pb_b64": "CgZ5bmsyMzAiRQogCgtCTC00…",
  "payload": {
    "entity_id": "ynk230", "is_deleted": false, "feed_timestamp": 1787895024,
    "vehicle_id": "ynk230", "vehicle_label": "230", "event_timestamp": 1787894938,
    "latitude": 42.20148849487305, "longitude": -71.06523895263672,
    "bearing": null, "speed": null, "odometer": null,
    "current_stop_sequence": null, "stop_id": null,
    "current_status": "IN_TRANSIT_TO", "congestion_level": null,
    "occupancy_status": null, "occupancy_percentage": null,
    "trip_id": "BL-40770992", "route_id": "Shuttle-Generic", "direction_id": null,
    "start_time": null, "start_date": null, "schedule_relationship": "ADDED"
  }
}
```

`null` means the feed did not set the field, which is different from
zero: a bus at bearing 0 is heading north. `raw_pb_b64` is the original
protobuf entity, so bronze can be re-decoded after a decoder fix without
re-fetching a feed that only ever shows the present. `ingest_ts` is the
producer's clock (pinned to a constant in this test record), and it is
what bronze partitions on.

## Tables

`make tables` creates thirteen Iceberg tables, and running it again
changes nothing:

| table | partitioned by | holds |
|---|---|---|
| `bronze.vehicle_positions_raw` | `hours(ingest_ts)` | every vehicle envelope, append-only, with Kafka provenance |
| `bronze.trip_updates_raw` | `hours(ingest_ts)` | every trip-update envelope, stop predictions nested |
| `silver.vehicle_positions` | `days(event_timestamp)` | deduplicated, flagged, joined to the schedule |
| `silver.late_events` | `days(event_timestamp)` | events past the watermark, with their lateness |
| `silver.trip_stop_predictions` | `days(event_timestamp)` | predictions exploded, unchanged ones collapsed |
| `silver.quarantine` | `days(quarantined_at)` | failed batches, whole, with the failing metric |
| `silver.gtfs_feed_versions` | | each static release loaded and its validity window |
| `silver.dim_routes` | `is_current` | Type 2 route history |
| `silver.dim_stops` | `is_current` | Type 2 stop history |
| `silver.dim_trips` | `is_current` | Type 2 trip history |
| `silver.schedule_stop_times` | `feed_version` | each release's timetable, as a snapshot |
| `ops.quality_runs` | `days(run_at)` | every gate run and every check, passing ones too |
| `ops.compaction_log` | `days(run_at)` | what each maintenance run rewrote |

dbt adds two staging views (`stg_vehicle_positions`, `stg_stop_arrivals`)
and six gold tables: `gold_on_time_performance`, `gold_headway_adherence`,
`gold_bunching`, `gold_dwell_times`, `gold_route_hourly` and
`gold_data_quality_daily`.

## Why MBTA and not LA Metro

The brief said to check LA Metro first. Its static GTFS is public, but
its GTFS-realtime sits behind Swiftly and needs an API key, which fails
the "runs with no signup" test. I checked this directly: `api.metro.net`
publishes an OpenAPI spec with no protobuf endpoints in it.

MBTA turned out to be the better source anyway, because it publishes
1,003 dated static GTFS archives with `feed_start_date` and
`feed_end_date` attached. That gives the slowly changing dimension a real
history: three loaded releases produce actual schedule drift to join
against, and no history had to be invented for the demo.

Any large agency works; the source is one line in `.env`.

## What the data looks like

A real feed is messy, and live polls measured how messy:

| | |
|---|---|
| VehiclePositions | ~790 vehicles/poll, 87 KB, ~3.4M events/day at a 20s poll |
| TripUpdates | ~2,100 trips carrying ~36,000 stop_time_updates per poll, 1.0 MB |
| Duplicate rate | 13.71% of bronze rows repeat a `(vehicle_id, event_timestamp)` already seen (68,215 rows, 58,863 distinct) |
| Vehicle report staleness | p50 7s, p95 54s, max 12,641s (one vehicle published 3.5 hours stale) |
| Trips absent from the static schedule | 6.7% on the full service day, mostly shuttles and `ADDED` trips |
| Stop predictions with neither arrival nor departure | 4.16%, 2,467 of 59,251 (`SKIPPED` stops) |

## The seven hard parts

### 1. Idempotent backfill

`make prove-idempotent DATE=2026-08-27` replays a full bronze partition
through silver twice and diffs the result. It checks more than the row
count:

```
idempotent backfill proof — lakehouse.silver.vehicle_positions for 2026-08-27
  pass 1  rows=   25656  vehicles=  820  checksum=54694822034027   (9.9s)
          snapshot 4106688565951746207  added_records=0  deleted_records=0
  pass 2  rows=   25656  vehicles=  820  checksum=54694822034027   (4.4s)
          snapshot 8887439076671196506  added_records=0  deleted_records=0
  checks
    [PASS] row count unchanged                    25656 -> 25656
    [PASS] content checksum unchanged             54694822034027 -> 54694822034027
    [PASS] second pass added no records           added_records=0
    [PASS] second pass deleted no records         deleted_records=0
    [PASS] both passes read the same bronze rows  29824 vs 29824
  IDEMPOTENT
```

The third and fourth checks matter most. Silver carries a
`content_hash` over every meaningful column, and the `MERGE` only updates
`WHEN MATCHED AND t.content_hash <> s.content_hash`. Replaying identical
data therefore rewrites zero files. A naive merge would rewrite the same
number of rows with a fresh `processed_at`, which passes a row-count
check while doubling storage on every replay.

Backfill calls the same `process_batch` the streaming job calls, on
purpose. If those two paths diverge, a reprocessed day stops matching a
streamed day, and nobody notices until a number is wrong in a meeting.

One qualification: the transform is idempotent but not stateless.
Detecting a GPS teleport needs the previous position per vehicle, which
usually lives in an earlier batch, so silver reads its own last known
position back before computing `lag()`. Replaying a partition twice in a
row is a no-op, which is what the proof shows. Replaying it after a later
partition has landed legitimately refines a few rows, because vehicles
at the boundary now have a predecessor they did not have before.
Promoting the 2026-08-28 partition and re-running this proof rewrote 100
of 26,143 rows (0.4%) on the first pass and zero on the second, so the
table converges. Without the read-back, the first ping per batch would
always look like a teleport.

### 2. Late and out-of-order events

Late events go to `silver.late_events` with their lateness and are still
merged into silver, so nothing is silently dropped.

Across both partitions, 0.119% of events arrive beyond the 10-minute
watermark: 70 of 58,863, with p95 arrival lag of 49.5s and a worst case
of 12,642s. The split is informative too. There were 21 on the full
service day (0.036%) against 49 in the single post-midnight hour (4.6%),
when the feed is thin and the agency's own publishing slows down.

Lateness is arrival lag (`ingest_ts − event_timestamp`), measured per
event. The first version measured distance from the batch maximum, and
that was a real bug: replaying two hours at once marked 16,608 of 20,730
rows (80%) as late purely because the batch spanned more than the
watermark. Arrival lag means the same thing in a 30-second micro-batch
and in a full-day backfill.

The table itself had the opposite problem for longer than it should
have. `late_events` was written with `append()`, which made it the only
non-idempotent part of the pipeline: replaying a partition re-recorded
every late row in it, and after a few replays and proof runs the table
held 480 rows for 70 distinct events, so the headline number was counting
reprocessing. It now takes the same `MERGE` on the same natural key as
silver, and
[`assert_late_events_no_duplicate_keys`](dbt/tests/assert_late_events_no_duplicate_keys.sql)
would have caught it on day one. It mirrors the silver test that had
been there all along.

### 3. SCD Type 2 on the static schedule

Three real MBTA releases (2026-08-07 → 08-10 → 08-12) produce real drift:

| dimension | total rows | current | historical | entities |
|---|---:|---:|---:|---:|
| `dim_routes` | 436 | 399 | 37 | 400 |
| `dim_stops` | 10,321 | 10,297 | 24 | 10,298 |
| `dim_trips` | 94,306 | 89,080 | 5,226 | 92,568 |

`make prove-scd2` shows the same `route_id` resolving to different
attributes depending only on the date asked about:

```
route Shuttle-AirportHaymarketExpress — 2 versions in the dimension
  valid_from   valid_to     is_current  route_sort_order  row_hash
  2026-08-07   2026-08-09   false       62621             24f6d6175a3a
  2026-08-10   NULL         true        62620             3f9023c74441

as-of resolution
  probe_date   route_sort_order  valid_from   valid_to     resolved_hash
  2026-08-07   62621             2026-08-07   2026-08-09   24f6d6175a3a
  2026-08-10   62620             2026-08-10   NULL         3f9023c74441

every probe date resolves to exactly one version
  probe_dates  resolving_to_exactly_one  ambiguous_or_unresolved
  436          436                       0
```

The last table matters most. A dimension can look reasonable and still
have a date that resolves to two rows or to none. The as-of join depends
on all 436 probe dates landing on exactly one version, and they do.

dbt asserts the invariants on every run: zero keys with two current
rows, zero overlapping validity windows, zero inverted windows, and zero
silver rows that matched a closed version.

Change detection uses a SHA-256 `row_hash` over the tracked attributes,
joined with the ASCII unit separator `0x1f`, with nulls written as `0x00`.
Neither byte can occur in a GTFS text field, so `("ab","c")` cannot
collide with `("a","bc")` and merge two different definitions into one
version. A test covers exactly that case.

### 4. Schema evolution

The evolved field exists in the real feed: MBTA populates
`multi_carriage_details` (per-carriage occupancy) on GTFS-RT for
multi-car trains. The v1 decoder leaves it out on purpose.

`make evolve`:

```
before   columns=32  data_files=11  records=68215  snapshots=1
  1. ALTER TABLE ADD COLUMN
     [PASS] metadata-only: no data files rewritten (11 -> 11)
  2. partitions written before the column existed
     v1 rows: 66,577 (0 non-null in `multi_carriage_details`)
     v2 rows:  1,638 (165 non-null in `multi_carriage_details`)
     [PASS] rows written before the column existed read as NULL, not as an error
     [PASS] rows written after it carry real data, same table, no migration
```

Both schema versions live in one table with no migration and no
backfill. Downstream dbt models keep running because they select named
columns instead of running `SELECT *` into a fixed contract. Iceberg
resolves columns by field ID instead of by position, which is why old
files read back correctly; a positional Hive schema would shift every
column one to the left.

### 5. Exactly-once, and where it breaks

Bronze is at-least-once and silver is idempotent by construction, so the
combination converges. Calling the pipeline exactly-once without that
qualification would be wrong.

Structured Streaming writes planned Kafka offsets to `offsets/N` before
executing batch N, and writes `commits/N` after the sink commits. The
Iceberg append and the checkpoint commit are two separate writes with no
shared transaction. If the process dies after Iceberg commits but before
`commits/N` lands, the restart re-executes batch N and appends those rows
a second time.

That produces a real duplicate. It is why every bronze row carries
`(kafka_partition, kafka_offset)`, so such duplicates are identifiable,
and it is silver's `MERGE` on the natural key that makes the pipeline
converge. The checkpoint alone cannot.

It can still break in three other places:

- The producer. Idempotent writes with `acks=all` (franz-go's default)
  remove broker-side retry duplicates, but a producer crash between
  handing records to the client and the flush loses whatever was
  buffered. That data is gone, since the feed is a live window, and the
  same fact is why bronze keeps the original protobuf bytes.
- The feed itself. The agency re-reports unchanged vehicles at a 13.71%
  rate. No delivery guarantee addresses that; only the dedup does.
- Silver's `MERGE`. It is atomic per commit, but a job killed mid-batch
  leaves the checkpoint behind and the batch re-runs. The merge is
  idempotent, so the re-run is correct, which is the reason to build it
  that way.

### 6. Quality gates that quarantine

A failing batch is written whole to `silver.quarantine` with the metric,
the threshold and a sample of offending rows, recorded in
`ops.quality_runs`, and withheld from silver, while the pipeline keeps
running. If the job failed instead, one bad 30-second window would stop
every downstream table, and the usual on-call response to that is to
disable the check.

`make quality-drill` forces a real quarantine:

```
  batch  2026-08-27  (29,824 rows, run 1ad5bc66)
  SIMULATED DEGRADATION: trip_id:0.4 (in-memory only; bronze is untouched)
    [FAIL] null_trip_id_pct       observed    40.1723  <= 5.0
    [PASS] stale_pct              observed     3.9130  <= 25.0
    [PASS] null_position_pct      observed     0.0000  <= 5.0
    [PASS] null_vehicle_id_pct    observed     0.0000  <= 1.0
    [PASS] min_row_count          observed 29824.0000  >= 1.0
  QUARANTINED — 1 check(s) failed; batch withheld from silver, pipeline continues
```

The same batch run undegraded records `null_trip_id_pct = 0.0` and
promotes. Both runs are in `ops.quality_runs` with every check, passing
ones included. A gate that logs only its failures cannot answer "was
this check even running last Tuesday?", and that is the question people
ask after a bad number ships.

The degradation is applied to an in-memory copy of a real batch, so
bronze is never modified, and the record is tagged `SIMULATED` so nobody
can mistake it for a live incident. Releasing a quarantined batch takes a
deliberate command (`gate.py --release`), which makes the table an audit
trail instead of a dead-letter queue nobody reads. The captured evidence
is in [`quality/evidence/quarantine_event.md`](quality/evidence/quarantine_event.md).

### 7. Small-file compaction

`make benchmark`, with full results in
[`benchmarks/compaction_results.md`](benchmarks/compaction_results.md):

| | data files | avg file size | total size | median query |
|---|---:|---:|---:|---:|
| before | 120 | 68.4 KB | 8.01 MB | 937.4 ms |
| after | 2 | 2,396.6 KB | 4.68 MB | 208.7 ms |

Median latency fell 77.7% (4.5×), and total size fell from 8.01 to
4.68 MB because larger row groups compress better. The 60 commits
produce 120 files instead of 60 because silver now spans two
service-date partitions and each commit writes into both. That is how
small-file counts multiply in a real table as partitions accumulate.

The benchmark first reproduces the fragmentation a 30-second trigger
creates, by writing real silver rows through the ordinary Iceberg writer
in 60 sequential commits: the same code path and commit-per-batch
behaviour, compressed in wall-clock time. Each phase is timed 7 times
with the cache cleared, and medians are reported because a single
cold/warm pair mostly measures the page cache.

The cost is per file. At 58,863 rows the data itself is trivial, and the
120 files account for all of it.

## Gold marts

dbt builds them over Trino in 6.2 seconds. All 23 dbt tests and 52
Python unit tests pass, plus the Go producer's own tests (see
[Tests and CI](#tests-and-ci)).

- `gold_on_time_performance` is measured against the schedule release in
  force on each trip's own service date. 51.8% of arrivals are on time
  overall (15,574 arrivals: 8,065 on time, 3,092 early, 4,417 late).
  Among routes with at least 100 observed arrivals it ranges from 35.4%
  to 99.1%. The Orange Line does best and the Green Line's E branch and
  the 64 bus do worst, which matches how those lines behave.
- `gold_headway_adherence` has the headway distribution and coefficient
  of variation per stop, route and hour.
- `gold_bunching` compares each headway against the local median,
  because a 3-minute gap is bunching on a 20-minute route and normal on
  the Red Line. 7.6% of 9,666 observed headways are bunched.
- `gold_dwell_times` is built from consecutive `STOPPED_AT` runs. 5,116
  visits are measurable and 10,937 are single-ping. Single-ping visits
  are counted separately instead of being averaged in as zero-second
  dwells, since two thirds of all stop visits fall below the poll's
  resolution and a mean would hide that.
- `gold_data_quality_daily` is the scorecard that says whether to trust
  the rest.

### What checking the output caught

Five findings, four of them bugs, all found by comparing a number with
something it should have matched.

On-time performance read 0% on every route, with a mean delay of about
14,700 seconds. GTFS times are local clock times and were being treated
as UTC, and 14,700 s is Boston's UTC−4 offset wearing a trenchcoat. They
are now converted noon-minus-12h per the GTFS spec (DST-safe), using
`agency_timezone` read from `agency.txt`. A hardcoded zone would work
right up until the repo is pointed at a different agency.

A dbt test failed on 7 non-positive headways, and that one was not a
bug. Four distinct vehicles (`y1292`, `y1286`, `y1284`, `y1317`) reported
`STOPPED_AT` stop 64 on route 749 in the same poll. Zero headway is real
at 20-second resolution and is maximal bunching, which `gold_bunching`
flags correctly. The test now asserts only that headway is non-negative,
since a negative value would mean the ordering assumption broke.

`service_date` fell back to the UTC calendar date. GTFS-RT usually
supplies `trip.start_date`, which is the service day, and silver prefers
it. When the feed omitted it, the fallback was `to_date(event_timestamp)`,
the UTC date. Boston is UTC−4, so every event between 20:00 local and
midnight was filed under the next service date and joined to the next
release's route definitions. It hit 36 of 26,143 rows (0.14%), only the
entities missing `start_date`. A timezone bug that small, and wrong in
only one direction, is easy to live with for months. The fallback now
converts through `agency_timezone` from `agency.txt`. 99% of the affected
rows turn out to be absent from the static schedule anyway: the feed
omits `start_date` for much the same entities it has no schedule for.

`late_events` was the one table that was not idempotent. Hard part 2
covers it: written with `append()`, replays inflated it to 480 rows for
70 real events, so the watermark headline was counting reprocessing. It
is now a `MERGE` with a dbt test.

`assert_scd2_windows_not_inverted` caught 1,953 rows with `valid_to`
before `valid_from`, which was corrupt dimension history. A `--force`
reload had re-applied the oldest release onto dimensions that had
already advanced to the newest one, so the close-out stamped
`valid_to = 2026-08-06` on rows whose `valid_from` was `2026-08-12`. The
close-out now only closes rows whose `valid_from` predates the incoming
release, which makes out-of-order replay safe. Of everything here, this
is the strongest argument for asserting invariants, because the
dimension looked fine by eye.

## Serving without the stack

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/dashboard-dark.png">
  <img alt="The dashboard: pipeline row counts and the data-quality panel, served from the frozen Parquet snapshot" src="docs/img/dashboard-light.png">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/dashboard-otp-dark.png">
  <img alt="On-time performance by route: 15,574 observed arrivals, 51.8% on time, with the per-route leaderboard beside the chart" src="docs/img/dashboard-otp-light.png">
</picture>

The screenshots are from the in-browser build, which runs the same
module and the same SQL with no server behind it.

The dashboard is the one part of this project you can look at instead of
reading about, and it needed Trino, Nessie, MinIO and Spark behind it,
about 7 GB of containers. Nothing free hosts that, so it runs three ways
over the same module and the same SQL:

| | live | snapshot | in-browser |
|---|---|---|---|
| engine | Trino over Iceberg (MinIO + Nessie) | DuckDB, in process | DuckDB on Pyodide |
| data | whatever the pipeline has written | frozen Parquet, committed to the repo | the same Parquet, fetched |
| needs | the container stack | four pip packages | a browser |
| size | | 616 KB, 11 tables | + ~38 MB runtime, cached |

The full write-up is in [`docs/serving.md`](docs/serving.md).

`make up` runs the live backend. `DASHBOARD_BACKEND` picks one
explicitly, and `auto` probes Trino's port and falls back.
`streamlit_app.py` pins the snapshot backend and then imports the same
dashboard module, so there is no second implementation to keep in step.

The SQL is written once, in [`serving/queries.py`](serving/queries.py),
in the subset both engines accept: `count(*) filter (where ...)` instead
of Trino's `count_if`, no catalog prefix, and explicit casts around every
division. Two panels cannot be portable, because the snapshot leaves out
the base tables on purpose (counting bronze rows needs bronze, and
counting dimension versions needs 94k rows of `dim_trips`), so the export
precomputes those two from the same query text.

`make verify-snapshot` checks that the engines agree. It runs every query
through both and compares positionally: same shape, same columns, same
values in the same order. Its first run found that
`order by arrivals desc limit 25` had no tiebreak, so the two engines returned a different
top 25 among equal arrival counts. The snapshot dashboard would have
shown a different leaderboard from the live one, and nothing else would
have noticed. Every `LIMIT` query now has a deterministic tiebreak, and a
test checks that they keep one.

```
  IDENTICAL — 12 queries, both engines, same rows in the same order
```

The snapshot is frozen, and the page says so on every load, with the
export timestamp. Showing a frozen number as a live one is the kind of
error the rest of this repo is built to prevent.

## The producer, rewritten in Go

The ingest service polls two protobuf feeds, decodes them and publishes
one JSON envelope per entity. It used to be Python and is now
[Go](producer/), a single static binary on a distroless image. It is
tested against what the Python producer actually emitted, in two ways.

First, the records are byte-identical. For the captured real feeds,
every Kafka key and value it produces equals what the Python producer
produced: 1,092 records, including a synthetic feed for paths real data
never reaches (non-ASCII, `-0.0`, exponent floats, missing trips). That
needed a small encoder, [`pyjson`](producer/pyjson/pyjson.go), because
Go's `encoding/json` writes `180` where Python wrote `180.0`, sorts keys,
and escapes different characters. CI regenerates the reference from
[`ingest/gtfs_rt.py`](ingest/gtfs_rt.py) on every push, so the reference
cannot drift either.

Second, the partitions match. librdkafka hashes keys with CRC-32, while
Go Kafka clients default to murmur2, which would have moved every
vehicle to a different partition at cutover. All 955 real keys were
produced through librdkafka, and the Go partitioner matches it on every
one.

Measured on the same live feeds and broker:

| | Python | Go |
|---|---|---|
| image | 859 MB (shared with other services) | 13.1 MB |
| decode + envelope, vehicle feed | 1.53 ms | 0.81 ms |
| decode + envelope, trip-updates feed | 16.9 ms | 9.0 ms |
| CPU over 3 minutes live | 1.06 s | 1.62 s |
| memory, median | 42 to 57 MiB (two runs) | 54 MiB |
| fetching the feed | ~45 ms | ~45 ms |

Decoding is 1.9× faster, and the end-to-end numbers did not move.
Python's hot path was already compiled code (the protobuf parser,
librdkafka and the JSON encoder are all C), so there was little
interpreter time to win back, and Go spends what it saves on garbage
collection. With Go's default collector the service sat at 98 MiB,
holding the previous trip-updates feed's garbage; `GOMEMLIMIT=40MiB`
brings it to 54 MiB for slightly more collection work. Fetch time is the
same for both clients, and so is its tail: the occasional 430 to 575 ms
request is MBTA's CDN serving a freshly updated feed, which the
per-phase log line (`fetch · decode · publish`) made visible.

The gain is in deployment. The producer is now a 13 MB image with no
interpreter, no C library and no repository mount, running as a
non-root user, and it is verified to be a drop-in replacement.

```bash
cd producer && go test ./...                          # parity, partitions, encoder
go test -run '^$' -bench . ./gtfsrt/                  # the decode benchmark
python scripts/bench_python_decode.py                 # its Python counterpart (from the repo root)
```

## Orchestration

The pipeline is defined once, in
[`orchestration/steps.py`](orchestration/steps.py). Dagster turns each
step into a software-defined asset, and Airflow turns it into a task,
with dependencies derived from the same list. Both were verified loading
the identical 8-node graph.

Two orchestrators usually drift apart when an argument is added to one
and not the other. Here they share one definition, and a test asserts
that every step's declared flags exist in the module it invokes, which
is how a `--date` / `--batch-date` mismatch got caught.

Every step also runs from the Makefile, so no part of the pipeline is
reachable only through an orchestrator.

## Lineage

Run `make up-lineage`, then open http://localhost:3000. This is real
captured lineage:

```
job: silver_dedup_join.write_delta.lakehouse_silver_vehicle_positions
   reads  bronze/vehicle_positions_raw
   reads  silver/dim_routes · dim_stops · dim_trips
   reads  silver/vehicle_positions
   writes silver/vehicle_positions
```

The MERGE reads its own target, which is what an upsert does, and the
lineage shows it directly. Details are in [`docs/lineage.md`](docs/lineage.md).

The listener is attached only when the collector answers. OpenLineage
runs on Spark's async event queue, and an emit failure propagates
through `tryOrStopSparkContext` and kills the job. A missing Marquez must
never be able to do that, and it did once, before the probe was added.

## Tests and CI

| suite | where | what it checks | count |
|---|---|---|---|
| Python unit tests | `tests/`, `make test-unit` | GTFS-RT decoding against captured feed bytes, SCD2 hashing and close-out, GPS rules, dedup, the orchestration step contract, every dashboard query on DuckDB | 52 (36 run outside the Spark container) |
| dbt tests | `dbt/`, `make dbt-test` | SCD2 invariants (one current row, no overlaps, no inverted windows), no duplicate keys in silver or `late_events`, non-negative headways, GPS outliers flagged rather than dropped, OTP joined to the schedule version in force | 23 |
| Go producer | `producer/`, `make test-producer` | byte parity with the Python reference on 1,092 records, librdkafka's partition on 955 keys, Python's float and string spellings on 31 awkward values | 4 test functions |
| backend parity | `make verify-snapshot` (needs the stack) | Trino and DuckDB return the same rows in the same order for all 12 dashboard queries | 12 queries |
| proofs | `make prove-idempotent`, `prove-scd2`, `evolve`, `quality-drill`, `benchmark` | the outputs quoted in this README | 5 |

GitHub Actions runs two jobs on every push and pull request
([`.github/workflows/ci.yml`](.github/workflows/ci.yml)). The `check` job
runs ruff and pytest, then a tripwire that fails if fewer than 25 tests
ran, because a missing dependency otherwise turns `importorskip` into a
silent pass. It also regenerates the Go producer's golden files from the
Python decoder and parses the compose file and the snapshot manifest.
The `producer` job runs `gofmt`, `go vet`, the Go tests under the race
detector, and a build of the container image.

## Deployment

The live site is two static pages on Vercel, built by
[`scripts/build_site.sh`](scripts/build_site.sh), which only copies files
into `build/`: the write-up, the dashboard page, the screenshots, and the
Python and Parquet the in-browser dashboard runs. Because it never
rewrites the Python, the deployed dashboard runs the repository's own
`serving/dashboard.py`.

Every file the dashboard fetches carries the deploy's commit
(`?v=<sha>`, from `VERCEL_GIT_COMMIT_SHA`) and is served as immutable.
Before that, a browser that had cached last hour's `dashboard.py` ran it
under this hour's requirements, and removing Plotly broke the page for
anyone who had visited recently.

A cold first visit downloads 38 MB and draws its first chart in about
7 s, down from 57.9 MB and 11.4 s. Plotly, an 18 MB wheel used for one
chart, became Altair, which Streamlit already ships. The page also
prefetches the Pyodide runtime, stdlib, pandas and numpy alongside
stlite's own JavaScript. DuckDB stays out of the prefetch: the worker
asks for its 10.7 MB wheel before a low-priority prefetch finishes, and
it downloaded twice. The write-up starts the same warm-up when a reader
hovers over or focuses a link to the dashboard.

The dashboard follows the system light or dark setting while it is open.
Pinning Streamlit's theme at load left dark text on a dark page after a
switch.

Both pages carry Open Graph tags and a 1200×630 preview card
(`docs/img/og-image.png`), and Vercel Web Analytics is on.

## Configuration

Everything is read from `.env` (copy `.env.example`). The Python services
read it through [`common/config.py`](common/config.py), and the Go
producer reads the same variables with the same defaults.

| variable | default | what it controls |
|---|---|---|
| `GTFS_RT_VEHICLE_POSITIONS_URL`, `GTFS_RT_TRIP_UPDATES_URL` | MBTA's CDN | the two realtime feeds |
| `GTFS_STATIC_URL`, `GTFS_STATIC_ARCHIVE_INDEX` | MBTA's CDN | the current static schedule and the archive of 1,003 dated releases |
| `GTFS_AGENCY` | `MBTA` | stamped on every envelope |
| `POLL_INTERVAL_VP`, `POLL_INTERVAL_TU` | `20`, `60` | seconds between polls |
| `INCLUDE_CARRIAGE_DETAILS` | `false` | emit `multi_carriage_details` (schema v2), step one of the schema-evolution demo |
| `KAFKA_BOOTSTRAP`, `TOPIC_VEHICLE_POSITIONS`, `TOPIC_TRIP_UPDATES` | `redpanda:9092`, `gtfsrt.*` | broker and topics |
| `WATERMARK_MINUTES` | `10` | how late an event can be before it is recorded as late |
| `QUALITY_MAX_NULL_TRIP_ID_PCT`, `QUALITY_MAX_STALE_PCT` | `5.0`, `25.0` | quality-gate thresholds |
| `STALE_THRESHOLD_SECONDS` | `120` | when a vehicle report counts as stale |
| `GPS_MAX_IMPLIED_SPEED_MPS`, `SERVICE_AREA_BBOX` | `45.0`, `41.1,-73.6,43.0,-69.6` | GPS outlier rules |
| `FALLBACK_AGENCY_TIMEZONE` | `America/New_York` | used only before `agency.txt` has been loaded |
| `CATALOG_NAME`, `NESSIE_URI`, `WAREHOUSE_BUCKET` | `lakehouse`, Nessie's REST endpoint, `lakehouse` | where the tables live |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | `admin`, `password` | MinIO, local development only |
| `OPENLINEAGE_URL` | `http://marquez:5000` | lineage collector, skipped when it does not answer |
| `*_VERSION` | pinned | every image version in the stack |

## Troubleshooting

- Containers sit in "Created" with no logs: a host port is taken. On
  macOS, AirPlay Receiver owns 5000, which is why Marquez is remapped to
  5010. `make doctor` names the port.
- Spark jobs fail oddly after a while: check free disk. Iceberg writes a
  snapshot per commit and a streaming trigger commits constantly.
  `make compact` reclaims space, and `make clean` drops the volumes.
- Everything is slow, or dbt hangs: Trino is capped at 1.5 GB and dbt
  runs with `threads: 2` for that reason. Four concurrent CTAS queries
  starve each other until the coordinator abandons them, which looks like
  a hang with no error.
- The dashboard is empty: run `make dbt`. The gold tables do not exist
  until it has.
- `streamlit run` fails outside Docker: use the venv in [Run it](#run-it).
  A `streamlit` on your `PATH` can be a stale launcher for a Python that
  no longer exists, and a global install may lack `duckdb`.
- The optional profiles do not all fit: on a 7.7 GiB Docker allocation,
  bring them up one at a time.

## Things I'd defend in an interview

### Iceberg vs Delta vs Hudi

I chose Iceberg for engine neutrality above all: Spark writes and Trino
reads the same tables through one REST catalog, with no Hive Metastore
and no engine-specific writer. Hidden partitioning makes
`hours(ingest_ts)` a table property, so no query has to remember to
filter on a partition column, and the partition spec can change without
rewriting history.

Delta has the better Spark-native story, and `OPTIMIZE ZORDER` is good,
but Delta is happiest inside Databricks and its Trino side is weaker.
Hudi is the right answer when upsert throughput on a primary key is the
dominant cost, since its MOR design is built for that. Its operational
surface (compaction services, table services, timeline management) is a
lot to take on, though, and its ecosystem support is the thinnest of the
three.

For a pipeline that is mostly appends with a moderate upsert rate, read
by two different engines, Iceberg is the least-regret choice.

### Why watermarking trades completeness for latency

A watermark is a bet that nothing older than N will still arrive. It
buys bounded state: without one, a streaming aggregation must keep every
window open forever in case a straggler arrives, and memory grows
without limit. The cost is that anything arriving past the frontier is
refused, so you get an answer sooner, computed on less data.

This pipeline upserts with `MERGE` and does not aggregate, so its state
lives in the table and not in the JVM heap. It can therefore accept a
late event correctly, and refusing one would throw away good data for no
benefit. The watermark here classifies events: anything past it is
recorded in `silver.late_events` with its lateness and still merged. The
price is that a MERGE may touch an older partition, which is why the
merge condition carries an explicit `event_timestamp` range to keep
partition pruning working.

A Flink job doing true event-time windowed aggregation could not
sidestep this trade-off.

### What happens to an in-flight query during compaction

Nothing happens to it. `rewrite_data_files` commits a new snapshot
pointing at the new files, and a query that started earlier keeps
reading the snapshot it resolved at start, from files that still exist
because `expire_snapshots` has not run yet. Iceberg readers pin a
snapshot id for the life of the query.

The danger is the second step. `expire_snapshots` deletes files that
only expired snapshots reference, so a retention window shorter than
your longest-running query will delete files out from under it. That is
why `make compact` runs rewrite, then rewrite_manifests, then expire,
with a 24-hour default retention, and why compaction alone makes the
table temporarily bigger: nothing is reclaimed until expiry.

### Why GPS outliers are flagged and kept

Dropping them silently shrinks the denominator of every coverage metric
and hides a real feed problem. If a vehicle starts teleporting because
an AVL unit is failing, someone should see that, and the pipeline should
not quietly launder it into clean-looking data.

So silver stores `is_gps_outlier`, `gps_outlier_reason`,
`implied_speed_mps` and `dist_from_prev_m`, and gold decides what to
exclude, in SQL where the decision stays visible. Observed: 0.024%
flagged, peaking at 85.4 m/s implied speed (191 mph), which is a real
teleport in the feed.

Detecting a teleport needs the previous position per vehicle, which
usually lives in a previous batch, so silver reads back the last known
position per vehicle before computing `lag()`. Without that, the first
ping of every vehicle in every batch would look like a teleport.

### Spark vs Flink

Spark is here because more job postings ask for it, and Flink is the
better tool for this problem. Flink has true event-time processing with
real watermark semantics and per-event latency, where Spark gives
micro-batches and a watermark that this pipeline ends up using for
classification instead of bounding state. Spark wins on the batch side:
the backfill, the SCD2 load and the compaction jobs are all naturally
batch, and running one engine for both is worth something.

## Layout

```
transit-lakehouse/
├── docker-compose.yml          profiles: default · ui · lineage · orchestration · airflow
├── Makefile                    up / seed / stream / backfill / quality / benchmark / test
├── common/config.py            every tunable, read from .env
├── producer/                   GTFS-RT → Redpanda in Go: one static binary, 13 MB image
│   ├── gtfsrt/                 decoder + envelopes, parity-tested against gtfs_rt.py
│   ├── pyjson/                 JSON written byte-for-byte as Python's json.dumps
│   └── testdata/               golden records, librdkafka partition assignments
├── ingest/
│   ├── gtfs_rt.py              reference decoder the Go producer is held to
│   └── static_gtfs_loader.py   SCD2 two-step upsert + timetable snapshots
├── streaming/
│   ├── create_tables.py        13 Iceberg tables
│   ├── bronze_ingest.py        Kafka → bronze, append-only
│   ├── silver_dedup_join.py    dedup · watermark · GPS flags · as-of join
│   ├── silver_trip_updates.py  explode + collapse predictions
│   ├── backfill.py             replay through the same code path
│   ├── prove_idempotent.py     hard part #1
│   ├── prove_scd2.py           hard part #3
│   ├── evolve_schema.py        hard part #4
│   └── maintenance.py          compaction · manifests · expiry
├── quality/gate.py             promote or quarantine, never crash
├── dbt/                        gold models + SCD2 invariant tests
├── orchestration/steps.py      one definition → Dagster + Airflow
├── benchmarks/                 compaction results, idempotency proof
├── serving/
│   ├── queries.py              every dashboard query, one portable dialect
│   ├── backends.py             Trino (live) or DuckDB (snapshot)
│   ├── export_snapshot.py      freeze gold → committed Parquet
│   ├── snapshot/               616 KB of it, so the dashboard needs no stack
│   └── dashboard.py            Streamlit over whichever backend answers
├── streamlit_app.py            run the dashboard with no stack behind it
├── site/                       the write-up + the in-browser dashboard
├── scripts/build_site.sh       copies pages + python + parquet into build/
├── vercel.json                 one static deployment for both pages
├── scripts/verify_snapshot.py  asserts both backends agree, row for row
├── tests/                      52 Python tests (the Go tests live in producer/)
└── docs/                       architecture · lineage · schema evolution · serving
```

## Make targets

```
make doctor            pre-flight: memory, disk, ports, synced folders
make up                core stack + tables
make seed              SCD2 dimensions (VERSIONS=3)
make stream            producer + bronze + silver
make backfill          DATE=YYYY-MM-DD
make prove-idempotent  hard part #1
make prove-scd2        hard part #3
make evolve            hard part #4
make quality           run the gate
make quality-drill     force a quarantine
make dbt               build + test gold
make benchmark         compaction before/after
make compact           rewrite + expire
make export-snapshot   freeze gold for the no-stack dashboard
make verify-snapshot   assert both dashboard backends agree
make dashboard-snapshot serve the dashboard from the frozen snapshot
make diagram           regenerate docs/architecture.{svg,png}
make test              52 unit tests + Go producer tests + 23 dbt tests
make test-producer     Go tests in a container, no local Go needed
make golden            regenerate the Go producer's reference records
make sql               interactive Trino shell
```

## Known limits

- One agency, one box. It is sized for a laptop: `local[*]` Spark, one
  Redpanda broker, and no HA anywhere.
- Dwell resolution is bounded below by the ~20s poll interval. Dwells
  shorter than 20s are indistinguishable, so p50 is reported next to the
  mean.
- GTFS-RT has no "arrived" event, so arrivals are inferred as the first
  `STOPPED_AT` ping of a contiguous run, and OTP inherits that
  approximation.
- `schedule_stop_times` is a per-release snapshot, without row
  versioning. At 2.2M rows per release, Type 2 would be disproportionate,
  and the release validity window already answers which schedule was in
  force.
- Marquez runs under emulation on Apple Silicon, because its image is
  amd64-only.

## License

MIT. See [LICENSE](LICENSE). MBTA data is used under the
[MBTA developer terms](https://www.mbta.com/developers).
