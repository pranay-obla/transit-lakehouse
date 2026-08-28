# transit-lakehouse

A streaming lakehouse over live MBTA GTFS-realtime data, built to make
correctness claims that can be *checked* rather than asserted: idempotent
backfill, late-arrival capture, Type 2 schedule dimensions, in-place
schema evolution, quality gates that quarantine instead of crashing, and
a compaction benchmark with the numbers attached.

**Redpanda → Spark Structured Streaming → Apache Iceberg on MinIO (Nessie
REST catalog) → dbt over Trino → Streamlit**, with OpenLineage to Marquez
and the pipeline defined once for both Dagster and Airflow.

Every number in this README was produced by the code in this repo against
the live feed. Nothing is illustrative.

---

## Run it

```bash
git clone <this repo> && cd transit-lakehouse
cp .env.example .env
make up          # core stack + Iceberg tables
make seed        # 3 real static GTFS releases as SCD2 dimensions
make stream      # producer + bronze + silver
```

Then `make dbt` and open **http://localhost:8501**.

`make doctor` runs first and checks the things that actually bite:
Docker's memory allocation, free disk, port conflicts, and whether the
repo is sitting in an iCloud/Dropbox folder where sync churn will eat
your Spark checkpoints.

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

**Sizing.** The default profile is budgeted at **6.8 GiB** and is designed
to fit Docker Desktop's default allocation. The optional profiles do not
all fit at once on a 7.7 GiB allocation — bring up one at a time, or
raise Docker's memory in Settings → Resources.

---

## Why MBTA and not LA Metro

The brief said to check LA Metro first. Its static GTFS is public, but
its **GTFS-realtime is behind Swiftly and requires an API key**, so it
fails the "runs with no signup" test. Verified directly — `api.metro.net`
publishes an OpenAPI spec with no protobuf endpoints in it.

MBTA turned out to be the better source anyway, for one reason that
matters to this project specifically: it publishes **1,003 dated static
GTFS archives** with `feed_start_date` / `feed_end_date` already
attached. That makes the slowly-changing-dimension problem *real* — three
loaded releases produce genuine schedule drift to join against — instead
of a synthetic history invented for the demo.

Any large agency works; the source is one line in `.env`.

---

## What the data actually looks like

Measured from live polls, not assumed:

| | |
|---|---|
| VehiclePositions | ~790 vehicles/poll, 87 KB, **~3.4M events/day** at a 20s poll |
| TripUpdates | ~2,100 trips carrying **~36,000** stop_time_updates per poll, 1.0 MB |
| Duplicate rate | **11.3–12.3%** of bronze rows repeat a `(vehicle_id, event_timestamp)` already seen |
| Vehicle report staleness | p50 9s, **p95 64s, max 1,321s** (22 minutes stale when published) |
| Trips absent from the static schedule | **5.62%** — shuttles and `ADDED` trips |
| Stop predictions with neither arrival nor departure | 5.2% (`SKIPPED` stops) |

That last one is the point of using a real feed: none of this dirt had to
be invented.

---

## The seven hard parts

### 1. Idempotent backfill

`make prove-idempotent DATE=2026-08-27` replays a full bronze partition
through silver twice and diffs the result. The claim is stronger than
"the row count matched":

```
idempotent backfill proof — lakehouse.silver.vehicle_positions for 2026-08-27
  pass 1  rows=   25656  vehicles=  820  checksum=54694822034027   (9.8s)
          snapshot 5343800397744311055  added_records=0  deleted_records=0
  pass 2  rows=   25656  vehicles=  820  checksum=54694822034027   (3.6s)
          snapshot 3535374508416242899  added_records=0  deleted_records=0
  checks
    [PASS] row count unchanged                    25656 -> 25656
    [PASS] content checksum unchanged             54694822034027 -> 54694822034027
    [PASS] second pass added no records           added_records=0
    [PASS] second pass deleted no records         deleted_records=0
    [PASS] both passes read the same bronze rows  29824 vs 29824
  IDEMPOTENT
```

The third and fourth checks are the ones that matter. Silver carries a
`content_hash` over every meaningful column, and the `MERGE` only updates
`WHEN MATCHED AND t.content_hash <> s.content_hash`. A replay of identical
data therefore rewrites **zero files** — not "the same number of rows with
a fresh `processed_at`", which would pass a naive row-count check while
doubling storage on every replay.

Backfill deliberately calls the same `process_batch` the streaming job
calls. The moment those two paths diverge is the moment a reprocessed day
stops matching a streamed day, and nobody notices until a number is wrong
in a meeting.

### 2. Late and out-of-order events

Late events go to `silver.late_events` with their lateness, and are still
merged. Nothing is silently dropped.

Observed on a full bronze partition: **0.08% of events arrive beyond the
10-minute watermark** (21 of 25,656), with p95 arrival lag of 47s.

Lateness is **arrival lag** (`ingest_ts − event_timestamp`), not distance
from the batch maximum. That distinction was a real bug: the
batch-relative definition marked **16,608 of 20,730 rows (80%)** as late
when replaying two hours at once, purely because the batch outspanned the
watermark. It said nothing about the data. Arrival lag means the same
thing in a 30-second micro-batch and in a full-day backfill.

### 3. SCD Type 2 on the static schedule

Three real MBTA releases (2026-08-07 → 08-10 → 08-12) produce genuine
drift:

| dimension | total rows | current | **historical** | entities |
|---|---:|---:|---:|---:|
| `dim_routes` | 436 | 399 | **37** | 400 |
| `dim_stops` | 10,321 | 10,297 | **24** | 10,298 |
| `dim_trips` | 94,306 | 89,080 | **5,226** | 92,568 |

`make prove-scd2` shows the same `route_id` resolving to different
attributes purely as a function of the date asked about:

```
route Shuttle-AirportHaymarket — 2 versions
  valid_from   valid_to     is_current  route_sort_order  row_hash
  2026-08-07   2026-08-09   false       62632             d1b1c00374e8
  2026-08-10   NULL         true        62631             cbb847e3efb1

as-of resolution
  probe_date   route_sort_order  resolved_hash
  2026-08-07   62632             d1b1c00374e8
  2026-08-10   62631             cbb847e3efb1
```

Invariants asserted in dbt on every run: **0** keys with two current rows,
**0** overlapping validity windows, **0** inverted windows, and **0**
silver rows that matched a closed version.

Change detection uses a SHA-256 `row_hash` over the tracked attributes,
joined with ASCII unit-separator `0x1f` and nulls as `0x00` — neither byte
can occur in a GTFS text field, so `("ab","c")` cannot collide with
`("a","bc")` and merge two genuinely different definitions into one
version. There is a test for exactly that.

### 4. Schema evolution

The evolved field is real, not invented: MBTA populates
`multi_carriage_details` (per-carriage occupancy) on GTFS-RT for
multi-car trains. The v1 decoder deliberately does not emit it.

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

Both schema versions coexist in one table with no migration and no
backfill. Downstream dbt models keep running because they select named
columns rather than `SELECT *` into a fixed contract, and Iceberg
resolves columns by **field ID** rather than position — which is why old
files read back correctly instead of shifting every column one to the
left the way a positional Hive schema would.

### 5. Exactly-once — and precisely where it breaks

**Bronze is at-least-once. Silver is idempotent by construction. The
combination converges.** That is the honest claim; "exactly-once" without
qualification would not be.

Structured Streaming writes planned Kafka offsets to `offsets/N` *before*
executing batch N and writes `commits/N` after the sink commits. The
Iceberg append and the checkpoint commit are **two separate writes with
no shared transaction**. If the process dies after Iceberg commits but
before `commits/N` lands, the restart re-executes batch N and appends
those rows a second time.

That is a real duplicate. It is why every bronze row carries
`(kafka_partition, kafka_offset)` — the duplicates are identifiable — and
why silver's `MERGE` on the natural key is what actually makes the
pipeline converge rather than the checkpoint.

Other places it can still break:
- **Producer retries.** `enable.idempotence=true` removes broker-side
  retry duplicates, but a producer crash between `produce()` and `flush()`
  loses whatever was buffered. That data is gone — the feed is a live
  window, which is why bronze keeps the original protobuf bytes.
- **The feed itself.** The agency re-reports unchanged vehicles at an
  11.3% rate. No delivery guarantee addresses that; only the dedup does.
- **Silver's `MERGE`.** Atomic per commit, but a job killed mid-batch
  leaves the checkpoint behind and the batch re-runs. Idempotent, so
  correct — which is the entire reason to build it that way.

### 6. Quality gates that quarantine

A failing batch is written whole to `silver.quarantine` with the metric,
the threshold and a sample of offending rows, recorded in
`ops.quality_runs`, and withheld from silver — **and the pipeline keeps
running**. Failing the job instead means one bad 30-second window stops
every downstream table, and the on-call response to that is invariably to
disable the check.

`make quality-drill` forces a real quarantine:

```
  batch  2026-08-27  (23,376 rows, run 2c51aaa8)
  SIMULATED DEGRADATION: trip_id:0.4 (in-memory only; bronze is untouched)
    [FAIL] null_trip_id_pct       observed    40.1908  <= 5.0
    [PASS] stale_pct              observed     3.8202  <= 25.0
    [PASS] null_position_pct      observed     0.0000  <= 5.0
    [PASS] null_vehicle_id_pct    observed     0.0000  <= 1.0
    [PASS] min_row_count          observed 23376.0000  >= 1.0
  QUARANTINED — 1 check(s) failed; batch withheld from silver, pipeline continues
```

The degradation is applied to an **in-memory copy** of a real batch —
bronze is never modified — and the record is tagged `SIMULATED` so it can
never be mistaken for a live incident. Releasing a quarantined batch is a
deliberate act (`gate.py --release`), which is what makes the table an
audit trail rather than a dead-letter queue nobody reads. Captured
evidence: [`quality/evidence/quarantine_event.md`](quality/evidence/quarantine_event.md).

### 7. Small-file compaction

`make benchmark` — full results in
[`benchmarks/compaction_results.md`](benchmarks/compaction_results.md):

| | data files | avg file size | total size | median query |
|---|---:|---:|---:|---:|
| before | 60 | 53.6 KB | 3.14 MB | **547.3 ms** |
| after | 1 | 1,727.1 KB | 1.69 MB | **132.5 ms** |

**75.8% lower median latency (4.1×)**, and total size fell 3.14 → 1.69 MB
because larger row groups compress better.

The benchmark first *reproduces* the fragmentation a 30-second trigger
produces, by writing real silver rows through the ordinary Iceberg writer
in 60 sequential commits. Same code path, same commit-per-batch
behaviour, compressed in wall-clock time. Each phase is timed 7 times
with the cache cleared; medians are reported because a single cold/warm
pair mostly measures the page cache.

The cost is **per file**, not per row: at 20,730 rows the data is
trivial and the 60 files are the entire cost.

---

## Gold marts

Built by dbt over Trino in **2.7 seconds**; **22/22 dbt tests** and **30/30 unit tests** pass.

- `gold_on_time_performance` — measured against the schedule release in
  force on each trip's own service date. **49.6% on time** overall
  (2,826 on-time / 1,077 early / 1,795 late); per route 23.6%–92.3%,
  with the Blue Line best and the Green Line branches worst, which
  matches how those lines actually behave.
- `gold_headway_adherence` — headway distribution and coefficient of
  variation per stop/route/hour.
- `gold_bunching` — headway against the *local* median, because a
  3-minute gap is bunching on a 20-minute route and normal on the Red
  Line. **8.5%** of observed headways are bunched.
- `gold_dwell_times` — from consecutive `STOPPED_AT` runs. Single-ping
  visits are counted separately rather than averaged in as zero-second
  dwells.
- `gold_data_quality_daily` — the scorecard that says whether to trust
  the rest.

### Three bugs worth mentioning, because checking output caught them

**OTP read 0% on every route** with a ~14,700-second mean delay. GTFS
times are **local clock times** and were being treated as UTC — 14,700s is
Boston's UTC-4 offset wearing a trenchcoat. Now converted noon-minus-12h
per the GTFS spec (DST-safe), using `agency_timezone` read from
`agency.txt` rather than a hardcoded zone, because hardcoding it works
right up until the repo is pointed at a different agency.

**A dbt test failed on 7 non-positive headways.** Not a bug: four
distinct vehicles (`y1292`, `y1286`, `y1284`, `y1317`) reported
`STOPPED_AT` stop 64 on route 749 in the same poll. Zero headway is real
at 20-second resolution and is maximal bunching, which `gold_bunching`
correctly flags. The test now asserts only that headway is non-negative —
a negative value would mean the ordering assumption broke.

**`assert_scd2_windows_not_inverted` caught 1,953 rows with `valid_to`
before `valid_from`** — genuinely corrupt dimension history. Cause: a
`--force` reload re-applied the oldest release onto dimensions that had
already advanced to the newest one, so the close-out stamped
`valid_to = 2026-08-06` on rows whose `valid_from` was `2026-08-12`. The
close-out now only closes rows whose `valid_from` predates the incoming
release, which makes out-of-order replay safe rather than merely
discouraged. This is the single best argument in the repo for asserting
invariants rather than eyeballing a dimension that looks fine.

---

## Orchestration

The pipeline is defined **once**, in
[`orchestration/steps.py`](orchestration/steps.py). Dagster turns each
step into a software-defined asset; Airflow turns it into a task, with
dependencies derived from the same list. Both were verified loading the
identical 8-node graph.

Two orchestrators normally drift — an argument added to one and not the
other — and here there is nothing to drift. A test asserts that every
step's declared flags actually exist in the module it invokes, which is
how a `--date` / `--batch-date` mismatch got caught.

Every step is also runnable from the Makefile, so no part of the pipeline
is reachable *only* through an orchestrator.

---

## Lineage

`make up-lineage`, then http://localhost:3000. Real captured lineage:

```
job: silver_dedup_join.write_delta.lakehouse_silver_vehicle_positions
   reads  bronze/vehicle_positions_raw
   reads  silver/dim_routes · dim_stops · dim_trips
   reads  silver/vehicle_positions
   writes silver/vehicle_positions
```

The MERGE reads its own target, which is what an upsert genuinely does —
visible here rather than inferred from source. Details in
[`docs/lineage.md`](docs/lineage.md).

The listener is attached **only when the collector actually answers**.
OpenLineage runs on Spark's async event queue, and an emit failure
propagates through `tryOrStopSparkContext` and kills the job — a missing
Marquez must never be able to do that. It did, once, before the probe was
added.

---

## Things I'd defend in an interview

### Iceberg vs Delta vs Hudi

**Iceberg**, for engine neutrality above all: Spark writes and Trino
reads the same tables through one REST catalog, with no Hive Metastore
and no engine-specific writer. Hidden partitioning means `hours(ingest_ts)`
is a table property, not a column every query has to remember to filter
on — and the partition spec can change without rewriting history.

**Delta** has the better Spark-native story and `OPTIMIZE ZORDER` is
genuinely good, but it is happiest inside Databricks and the Trino side
is weaker. **Hudi** is the right answer when upsert throughput on a
primary key is the dominant cost — its MOR design is built for exactly
that — but its operational surface (compaction services, table services,
timeline management) is a lot to take on, and its ecosystem support is
the thinnest of the three.

For a pipeline that is mostly appends with a moderate upsert rate, read
by two different engines, Iceberg is the least-regret choice.

### Why watermarking trades completeness for latency

A watermark is a bet that nothing older than *N* will still arrive. It
buys **bounded state** — without it, a streaming aggregation must keep
every window open forever in case a straggler shows up, and memory grows
without limit. The cost is that anything arriving past the frontier is
refused: you get an answer sooner, computed on less data.

This pipeline upserts with `MERGE` rather than aggregating, so its state
is *the table*, not the JVM heap. That means it **can** accept a late
event correctly, and refusing one would be discarding good data for no
benefit. So the watermark here does not gate correctness — it
**classifies**: events past it are recorded in `silver.late_events` with
their lateness and still merged. The price is that a MERGE may touch an
older partition, which is why the merge condition carries an explicit
`event_timestamp` range to keep partition pruning alive.

With a Flink job doing true event-time windowed aggregation, this
trade-off would be unavoidable rather than sidestepped.

### What happens to an in-flight query during compaction

Nothing. `rewrite_data_files` commits a *new snapshot* pointing at the new
files; a query that started earlier keeps reading the snapshot it
resolved at start, from files that still exist because
`expire_snapshots` has not run yet. Iceberg readers pin a snapshot id for
the life of the query.

The danger is the *second* step. `expire_snapshots` deletes files that
only expired snapshots reference — so a retention window shorter than
your longest-running query will delete files out from under it. That is
why `make compact` runs rewrite → rewrite_manifests → expire in that
order with a 24-hour default retention, and why compaction alone makes
the table temporarily *bigger*: nothing is reclaimed until expiry.

### Why GPS outliers are flagged, not dropped

Dropping them silently shrinks the denominator of every coverage metric
and hides a real feed problem. If a vehicle starts teleporting because an
AVL unit is failing, that is an operational fact someone should see — not
something the pipeline should quietly launder into clean-looking data.

So silver stores `is_gps_outlier`, `gps_outlier_reason`,
`implied_speed_mps` and `dist_from_prev_m`, and **gold** decides what to
exclude — a decision that stays visible in SQL rather than buried in a
Spark job. Observed: 0.024% flagged, peaking at 85.4 m/s implied speed
(191 mph), which is a real teleport in the feed.

Detecting it requires the previous position per vehicle, which usually
lives in a *previous batch*, so silver reads back the last known position
per vehicle before computing `lag()`. Without that, the first ping of
every vehicle in every batch looks like a teleport.

### Spark vs Flink

Spark is here because more postings ask for it, and the honest answer is
that **Flink is the better tool for this problem**: true event-time
processing with real watermark semantics and per-event latency, rather
than micro-batches with a watermark that this pipeline ends up using for
classification instead of state bounding. Spark wins on the batch side —
the backfill, the SCD2 load and the compaction jobs are all naturally
batch, and running one engine for both is worth something.

---

## Layout

```
transit-lakehouse/
├── docker-compose.yml          profiles: default · ui · lineage · orchestration · airflow
├── Makefile                    up / seed / stream / backfill / quality / benchmark / test
├── common/config.py            every tunable, read from .env
├── ingest/
│   ├── gtfs_rt.py              protobuf decoding, enum labels, HasField handling
│   ├── producer.py             → Redpanda, idempotent, conditional GET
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
├── serving/dashboard.py        Streamlit over Trino
├── tests/                      30 tests
└── docs/                       architecture · lineage · schema evolution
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
make test              30 unit tests + dbt tests
make sql               interactive Trino shell
```

## Known limits

- **One agency, one box.** Sized for a laptop; `local[*]` Spark, one
  Redpanda broker, no HA anywhere.
- **Dwell resolution** is bounded below by the ~20s poll interval.
  Sub-20s dwells are indistinguishable, so p50 is reported next to the
  mean.
- **Arrival inference.** GTFS-RT has no "arrived" event; arrivals are the
  first `STOPPED_AT` ping of a contiguous run. OTP inherits that
  approximation.
- **`schedule_stop_times` is a per-release snapshot**, not row-versioned.
  2.2M rows per release makes Type 2 disproportionate, and the release
  validity window already answers "which schedule was in force".
- **Marquez runs under emulation** on Apple Silicon (amd64-only image).
