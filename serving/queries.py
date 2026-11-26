"""Every query the dashboard runs, in one place.

The dashboard has two backends — Trino against the live Iceberg tables,
and DuckDB against a committed Parquet snapshot of the same tables — so
the SQL here is written in the subset both engines accept:

  * ``count(*) filter (where ...)`` instead of Trino's ``count_if``
  * no catalog prefix: Trino is connected with ``catalog=lakehouse`` and
    DuckDB gets schemas of the same names, so ``gold.gold_bunching``
    resolves in both
  * explicit ``cast(... as double)`` around every division, because the
    gold tables carry ``decimal(38,16)`` percentages and the two engines
    disagree about what a decimal divided by a bigint is

Writing it twice would guarantee the deployed dashboard and the local one
eventually disagree about a number, which is the failure this whole repo
is built to avoid.

Two panels cannot be portable, because the snapshot deliberately does not
ship the base tables: counting bronze rows needs bronze, and counting
dimension versions needs 94k rows of ``dim_trips``. Those two carry a
``snapshot`` variant that reads a small table the export precomputes.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Query:
    """One panel's SQL.

    ``live`` runs on Trino. ``snapshot`` runs on DuckDB over the exported
    Parquet; when it is None the ``live`` SQL is portable and is used for
    both, which is the case for every query but two.
    """

    live: str
    snapshot: str | None = None
    #: When set, the export runs ``live`` and stores the result as this
    #: table, which is what the ``snapshot`` variant then reads.
    materialize_as: str | None = None

    def for_backend(self, kind: str) -> str:
        if kind == "snapshot" and self.snapshot:
            return self.snapshot
        return self.live


# ── panels that need the base tables, so the snapshot precomputes them ──

LAYER_COUNTS = Query(
    # ORDER BY is not decorative: a bare UNION ALL returns rows in
    # whatever order the engine likes, which scrambled the tiles and put
    # two tables both labelled "vehicle_positions" in random positions.
    live="""
        select * from (
            select 1 as ord, 'bronze' as layer, 'vehicle_positions' as tbl,
                   count(*) as row_count from bronze.vehicle_positions_raw
            union all select 2, 'bronze', 'trip_updates',      count(*) from bronze.trip_updates_raw
            union all select 3, 'silver', 'vehicle_positions', count(*) from silver.vehicle_positions
            union all select 4, 'silver', 'stop_predictions',  count(*) from silver.trip_stop_predictions
            union all select 5, 'silver', 'late_events',       count(*) from silver.late_events
            union all select 6, 'silver', 'quarantine',        count(*) from silver.quarantine
        ) t order by ord
    """,
    snapshot="select ord, layer, tbl, row_count from ops.layer_counts order by ord",
    materialize_as="ops.layer_counts",
)

DIM_VERSIONS = Query(
    live="""
        select * from (
            select 1 as ord, 'routes' as dim, count(*) as total,
                   count(*) filter (where is_current)     as current_rows,
                   count(*) filter (where not is_current) as historical
            from silver.dim_routes
            union all select 2, 'stops', count(*),
                   count(*) filter (where is_current),
                   count(*) filter (where not is_current)
            from silver.dim_stops
            union all select 3, 'trips', count(*),
                   count(*) filter (where is_current),
                   count(*) filter (where not is_current)
            from silver.dim_trips
        ) t order by ord
    """,
    snapshot="select ord, dim, total, current_rows, historical from ops.dim_versions order by ord",
    materialize_as="ops.dim_versions",
)

# ── portable panels ─────────────────────────────────────────────────────

DATA_QUALITY_DAILY = Query("""
    select service_date, total_events, vehicles, routes,
           cast(gps_outlier_pct as double)  as gps_outlier_pct,
           cast(stale_pct as double)        as stale_pct,
           cast(off_schedule_pct as double) as off_schedule_pct,
           late_events,
           cast(late_event_pct as double)   as late_event_pct,
           p95_arrival_lag_seconds,
           max_lateness_seconds
    from gold.gold_data_quality_daily
    order by service_date desc
""")

OTP_BY_ROUTE = Query("""
    select route_id,
           sum(observed_arrivals) as arrivals,
           sum(on_time) as on_time, sum(early) as early, sum(late) as late,
           cast(round(100.0 * sum(on_time) / nullif(cast(sum(observed_arrivals) as double), 0), 1) as double) as on_time_pct,
           cast(round(avg(avg_delay_seconds), 0) as double) as avg_delay_s
    from gold.gold_on_time_performance
    group by route_id
    having sum(observed_arrivals) >= 10
    -- route_id breaks ties: without it the two engines pick a different
    -- top 25 among equal arrival counts, so the hosted dashboard and the
    -- local one disagree. Found by scripts/verify_snapshot.py.
    order by arrivals desc, route_id
    limit 25
""")

OTP_TOTALS = Query("""
    select sum(observed_arrivals) as arrivals,
           sum(on_time) as on_time, sum(early) as early, sum(late) as late,
           cast(round(100.0 * sum(on_time) / nullif(cast(sum(observed_arrivals) as double), 0), 1) as double) as on_time_pct
    from gold.gold_on_time_performance
""")

HEADWAY_WORST = Query("""
    select route_id,
           cast(round(avg(median_headway_seconds) / 60.0, 1) as double) as median_headway_min,
           cast(round(avg(headway_cv), 3) as double) as headway_cv,
           sum(observed_headways) as observed
    from gold.gold_headway_adherence
    group by route_id
    having sum(observed_headways) >= 5
    order by headway_cv desc, route_id
    limit 15
""")

BUNCHING_WORST = Query("""
    select route_id, count(*) as headways,
           count(*) filter (where is_bunched) as bunched,
           cast(round(100.0 * count(*) filter (where is_bunched) / cast(count(*) as double), 1) as double) as bunched_pct
    from gold.gold_bunching
    group by route_id
    having count(*) >= 5
    order by bunched_pct desc, route_id
    limit 15
""")

BUNCHING_TOTAL = Query("""
    select count(*) as headways,
           count(*) filter (where is_bunched) as bunched,
           cast(round(100.0 * count(*) filter (where is_bunched) / cast(count(*) as double), 1) as double) as bunched_pct
    from gold.gold_bunching
""")

DWELL_TOP = Query("""
    select stop_name, route_id,
           sum(measurable_visits) as visits,
           cast(round(avg(avg_dwell_seconds), 1) as double) as avg_dwell_s,
           cast(round(avg(p90_dwell_seconds), 1) as double) as p90_dwell_s
    from gold.gold_dwell_times
    where stop_name is not null and measurable_visits > 0
    group by stop_name, route_id
    having sum(measurable_visits) >= 3
    order by avg_dwell_s desc, stop_name, route_id
    limit 20
""")

FEED_VERSIONS = Query("""
    select feed_start_date, feed_end_date, agency_timezone,
           n_routes, n_stops, n_trips
    from silver.gtfs_feed_versions
    order by feed_start_date
""")

QUARANTINE = Query("""
    select quarantined_at, failed_check, observed_value, threshold_value,
           row_count, released
    from silver.quarantine
    order by quarantined_at desc, failed_check
    limit 10
""")

QUALITY_RUNS = Query("""
    select run_at, check_name, metric_value, threshold, passed, action
    from ops.quality_runs
    order by run_at desc, check_name
    limit 12
""")

#: Base tables copied into the snapshot verbatim. Every portable query
#: above reads only from these, which is what keeps the two backends
#: answering the same question.
SNAPSHOT_TABLES: tuple[str, ...] = (
    "gold.gold_on_time_performance",
    "gold.gold_headway_adherence",
    "gold.gold_bunching",
    "gold.gold_dwell_times",
    "gold.gold_data_quality_daily",
    "gold.gold_route_hourly",
    "silver.gtfs_feed_versions",
    "silver.quarantine",
    "ops.quality_runs",
)

#: Queries whose results the export materializes as small tables.
SNAPSHOT_DERIVED: tuple[Query, ...] = (LAYER_COUNTS, DIM_VERSIONS)
