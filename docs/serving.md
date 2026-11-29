# Serving — one dashboard, three engines

The dashboard is the last box in the medallion chain and the only part of
this project that can be *shown* rather than described. It reads the gold
tables dbt builds, which closes the loop: dbt writes gold through Trino,
the dashboard reads it back through Trino, and Iceberg's engine-neutrality
claim gets exercised rather than asserted.

It runs in three places, and the point of the design is that all three
run **the same module over the same SQL**.

| | live | snapshot | in-browser |
|---|---|---|---|
| engine | Trino over Iceberg (MinIO + Nessie) | DuckDB, in process | DuckDB on Pyodide |
| data | whatever the pipeline has written | frozen Parquet, committed | the same Parquet, fetched |
| needs | the container stack | four pip packages | a browser |
| started by | `make up` | `streamlit run streamlit_app.py` | opening `site/dashboard.html` |
| cost | ~7 GB of containers | 616 KB | 616 KB + ~38 MB runtime, cached after first load |

## Why there is more than one

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/dashboard-dark.png">
  <img alt="The dashboard: pipeline row counts and the data-quality panel, served from the frozen Parquet snapshot" src="img/dashboard-light.png">
</picture>


The live backend is the real thing, and it needs Redpanda, Spark, MinIO,
Nessie and Trino behind it. That is a reasonable price to run a pipeline
and an unreasonable one to look at a bar chart, so
`serving/export_snapshot.py` freezes the gold tables into Parquet that is
committed to the repo. The third is the second one moved into the
browser: [stlite](https://github.com/whitphx/stlite) compiles CPython to
WebAssembly, `duckdb` is in the Pyodide package set, and the result is a
dashboard that deploys as static files.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/dashboard-otp-dark.png">
  <img alt="On-time performance by route: 15,574 observed arrivals, 51.8% on time, with the per-route leaderboard beside the chart" src="img/dashboard-otp-light.png">
</picture>

Both shots are the in-browser build, captured from `site/dashboard.html`
with no stack running. Regenerate them after an export with
`bash scripts/build_site.sh` and a fresh screenshot.

## How the SQL stays honest

Every query lives once, in [`serving/queries.py`](../serving/queries.py),
written in the subset Trino and DuckDB both accept:

* `count(*) filter (where ...)` rather than Trino's `count_if`
* no catalog prefix — Trino connects with `catalog=lakehouse`, and DuckDB
  gets schemas of the same names
* explicit `cast(... as double)` around every division, because the gold
  tables carry `decimal(38,16)` and the two engines disagree about what a
  decimal divided by a bigint is
* a deterministic tiebreak before every `LIMIT`

Two panels cannot be portable, because the snapshot deliberately omits the
base tables: counting bronze rows needs bronze, and counting dimension
versions needs 94k rows of `dim_trips`. Those two carry a `snapshot`
variant that reads a small table the export precomputes from the same
query text.

**And something checks it.** `make verify-snapshot` runs all 12 queries
through both engines and compares positionally — same shape, same columns,
same values in the same order:

```
  IDENTICAL — 12 queries, both engines, same rows in the same order
```

It earned its keep on the first run, catching that `order by arrivals desc
limit 25` had no tiebreak, so the two engines returned a *different top 25*
among equal arrival counts. The in-browser copy runs that same query text
through the same DuckDB, so it inherits the guarantee rather than needing
its own.

## Two compatibility seams worth knowing

**The backend never guesses silently.** `DASHBOARD_BACKEND` selects
explicitly; `auto` probes Trino's port and falls back. `streamlit_app.py`
pins `snapshot` with `setdefault`, so pointing it at a live Trino still
works. The page states on every load which backend answered and when the
export was taken — a frozen number presented as a live one is the exact
dishonesty the rest of this repo is built to avoid.

**Streamlit renamed an argument.** `use_container_width=True` became
`width="stretch"` in 1.49. The repo pins 1.67, but stlite bundles an older
build, and passing the wrong spelling is not a deprecation warning — older
builds raise `TypeError: 'str' object cannot be interpreted as an integer`.
`serving/dashboard.py` therefore asks `streamlit.__version__` once at
import and spells it accordingly. This is the only concession the module
makes to running in three places.

## Refreshing the frozen copy

```bash
make export-snapshot    # gold -> serving/snapshot/*.parquet, through Trino
make verify-snapshot    # assert both engines still agree
bash scripts/build_site.sh   # copy pages + python + parquet into build/
```

The export writes a `manifest.json` recording when it ran, from where, and
how many rows, and the dashboard displays it. `scripts/build_site.sh` only
*copies* — it never rewrites the Python it ships, because the moment it
did, "the deployed dashboard runs the same module" would stop being true.
