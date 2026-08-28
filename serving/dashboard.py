"""Streamlit dashboard over Trino.

Deliberately leads with data quality rather than burying it. Every
operational number on this page is conditioned on how much of the feed
was usable, and a dashboard that shows on-time percentage without showing
that 5.6% of trips were not in the schedule is quietly lying.
"""
from __future__ import annotations

import os
from datetime import date

import pandas as pd
import plotly.express as px
import streamlit as st
from trino.dbapi import connect

st.set_page_config(page_title="Transit Lakehouse", page_icon="🚊", layout="wide")

TRINO_HOST = os.getenv("TRINO_HOST", "localhost")
TRINO_PORT = int(os.getenv("TRINO_PORT", "8080"))


@st.cache_resource
def _conn():
    return connect(host=TRINO_HOST, port=TRINO_PORT, user="dashboard", catalog="lakehouse")


@st.cache_data(ttl=60)
def q(sql: str) -> pd.DataFrame:
    cur = _conn().cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cols = [d[0] for d in cur.description]
    return pd.DataFrame(rows, columns=cols)


def safe(sql: str) -> pd.DataFrame:
    """Return an empty frame instead of a traceback for a table that has
    not been built yet -- a reviewer running this before `make dbt`
    should see an empty panel, not a stack trace."""
    try:
        return q(sql)
    except Exception as exc:  # noqa: BLE001
        st.caption(f"not available yet — {str(exc)[:160]}")
        return pd.DataFrame()


st.title("🚊 Transit Lakehouse")
st.caption(
    "MBTA GTFS-realtime → Redpanda → Spark Structured Streaming → Iceberg on MinIO → Trino. "
    "Every figure below is computed from the medallion tables, not from the live feed."
)

# ── pipeline health ─────────────────────────────────────────────────────
st.header("Pipeline")

# ORDER BY is not decorative here: a bare UNION ALL returns rows in
# whatever order the engine likes, which scrambled the tiles and put two
# tables both labelled "vehicle_positions" in random positions.
counts = safe("""
    SELECT * FROM (
        SELECT 1 AS ord, 'bronze · vehicle_positions' AS tbl, count(*) AS rows
          FROM lakehouse.bronze.vehicle_positions_raw
        UNION ALL SELECT 2, 'bronze · trip_updates', count(*)
          FROM lakehouse.bronze.trip_updates_raw
        UNION ALL SELECT 3, 'silver · vehicle_positions', count(*)
          FROM lakehouse.silver.vehicle_positions
        UNION ALL SELECT 4, 'silver · stop_predictions', count(*)
          FROM lakehouse.silver.trip_stop_predictions
        UNION ALL SELECT 5, 'silver · late_events', count(*)
          FROM lakehouse.silver.late_events
        UNION ALL SELECT 6, 'silver · quarantine', count(*)
          FROM lakehouse.silver.quarantine
    ) ORDER BY ord
""")
if not counts.empty:
    cols = st.columns(len(counts))
    for col, (_, r) in zip(cols, counts.iterrows()):
        layer, name = r["tbl"].split(" · ")
        col.metric(name, f"{int(r['rows']):,}")
        col.caption(layer)

# ── data quality first ──────────────────────────────────────────────────
st.header("Data quality")
st.caption(
    "GPS outliers are flagged, never dropped. Trips absent from the static "
    "schedule are overwhelmingly shuttles and ADDED trips, which is a real "
    "property of the feed rather than a defect in the pipeline."
)

dq = safe("""
    SELECT service_date, total_events, vehicles, routes,
           gps_outlier_pct, stale_pct, off_schedule_pct,
           late_events, late_event_pct, p95_arrival_lag_seconds
    FROM lakehouse.gold.gold_data_quality_daily
    ORDER BY service_date DESC
""")
if not dq.empty:
    latest = dq.iloc[0]
    c = st.columns(6)
    c[0].metric("events", f"{int(latest['total_events']):,}")
    c[1].metric("GPS outliers", f"{float(latest['gps_outlier_pct']):.3f}%")
    c[2].metric("stale", f"{float(latest['stale_pct']):.2f}%")
    c[3].metric("off-schedule trips", f"{float(latest['off_schedule_pct']):.2f}%")
    c[4].metric("late arrivals", f"{int(latest['late_events']):,}")
    c[5].metric("p95 arrival lag", f"{float(latest['p95_arrival_lag_seconds']):.0f}s")
    with st.expander("daily quality history"):
        st.dataframe(dq, use_container_width=True, hide_index=True)

# ── on-time performance ─────────────────────────────────────────────────
st.header("On-time performance")
st.caption(
    "Measured against the schedule release in force on each trip's own service "
    "date (SCD Type 2), not against today's timetable. On time = between 1 minute "
    "early and 5 minutes late."
)

otp = safe("""
    SELECT route_id,
           sum(observed_arrivals) AS arrivals,
           sum(on_time) AS on_time, sum(early) AS early, sum(late) AS late,
           cast(round(100.0 * sum(on_time) / nullif(sum(observed_arrivals), 0), 1) AS double) AS on_time_pct,
           cast(round(avg(avg_delay_seconds), 0) AS double) AS avg_delay_s
    FROM lakehouse.gold.gold_on_time_performance
    GROUP BY route_id
    HAVING sum(observed_arrivals) >= 10
    ORDER BY arrivals DESC
    LIMIT 25
""")
if not otp.empty:
    left, right = st.columns([3, 2])
    with left:
        fig = px.bar(
            otp.sort_values("on_time_pct"), x="on_time_pct", y="route_id",
            orientation="h", labels={"on_time_pct": "on time %", "route_id": ""},
            height=620, color="on_time_pct", color_continuous_scale="RdYlGn",
            range_color=(0, 100),
        )
        fig.update_layout(coloraxis_showscale=False, margin=dict(l=0, r=0, t=10, b=0))
        st.plotly_chart(fig, use_container_width=True)
    with right:
        st.dataframe(otp, use_container_width=True, hide_index=True, height=620)

# ── headway and bunching ────────────────────────────────────────────────
st.header("Headway & bunching")
st.caption(
    "Bunching is measured relative to the local median headway for each "
    "stop/route/hour: a 3-minute gap is bunching on a 20-minute route and "
    "normal on the Red Line."
)

col1, col2 = st.columns(2)
with col1:
    hw = safe("""
        SELECT route_id,
               cast(round(avg(median_headway_seconds) / 60.0, 1) AS double) AS median_headway_min,
               cast(round(avg(headway_cv), 3) AS double) AS headway_cv,
               sum(observed_headways) AS observed
        FROM lakehouse.gold.gold_headway_adherence
        GROUP BY route_id HAVING sum(observed_headways) >= 5
        ORDER BY headway_cv DESC LIMIT 15
    """)
    if not hw.empty:
        st.caption("Least regular routes (headway coefficient of variation)")
        st.dataframe(hw, use_container_width=True, hide_index=True)

with col2:
    bunch = safe("""
        SELECT route_id, count(*) AS headways,
               count_if(is_bunched) AS bunched,
               cast(round(100.0 * count_if(is_bunched) / count(*), 1) AS double) AS bunched_pct
        FROM lakehouse.gold.gold_bunching
        GROUP BY route_id HAVING count(*) >= 5
        ORDER BY bunched_pct DESC LIMIT 15
    """)
    if not bunch.empty:
        st.caption("Most bunched routes")
        st.dataframe(bunch, use_container_width=True, hide_index=True)

# ── dwell ───────────────────────────────────────────────────────────────
st.header("Dwell time")
st.caption(
    "Inferred from consecutive STOPPED_AT reports, so resolution is bounded "
    "below by the ~20s poll interval. Single-ping visits are counted "
    "separately rather than averaged in as zero-second dwells."
)
dwell = safe("""
    SELECT stop_name, route_id,
           sum(measurable_visits) AS visits,
           cast(round(avg(avg_dwell_seconds), 1) AS double) AS avg_dwell_s,
           cast(round(avg(p90_dwell_seconds), 1) AS double) AS p90_dwell_s
    FROM lakehouse.gold.gold_dwell_times
    WHERE stop_name IS NOT NULL AND measurable_visits > 0
    GROUP BY stop_name, route_id
    HAVING sum(measurable_visits) >= 3
    ORDER BY avg_dwell_s DESC LIMIT 20
""")
if not dwell.empty:
    st.dataframe(dwell, use_container_width=True, hide_index=True)

# ── SCD2 + quarantine, the parts reviewers ask about ────────────────────
st.header("Schedule versions & quarantine")
c1, c2 = st.columns(2)
with c1:
    st.caption("Static GTFS releases loaded (SCD Type 2 source)")
    st.dataframe(
        safe("""
            SELECT feed_start_date, feed_end_date, agency_timezone,
                   n_routes, n_stops, n_trips
            FROM lakehouse.silver.gtfs_feed_versions ORDER BY feed_start_date
        """), use_container_width=True, hide_index=True)
    st.caption("Dimension versions (historical rows = real schedule drift)")
    st.dataframe(
        safe("""
            SELECT 'routes' AS dim, count(*) AS total,
                   count_if(is_current) AS current, count_if(NOT is_current) AS historical
            FROM lakehouse.silver.dim_routes
            UNION ALL SELECT 'stops', count(*), count_if(is_current), count_if(NOT is_current)
            FROM lakehouse.silver.dim_stops
            UNION ALL SELECT 'trips', count(*), count_if(is_current), count_if(NOT is_current)
            FROM lakehouse.silver.dim_trips
        """), use_container_width=True, hide_index=True)

with c2:
    st.caption("Quarantined batches — withheld from silver, pipeline kept running")
    st.dataframe(
        safe("""
            SELECT quarantined_at, failed_check, observed_value, threshold_value,
                   row_count, released
            FROM lakehouse.silver.quarantine ORDER BY quarantined_at DESC LIMIT 10
        """), use_container_width=True, hide_index=True)
    st.caption("Recent quality gate runs")
    st.dataframe(
        safe("""
            SELECT run_at, check_name, metric_value, threshold, passed, action
            FROM lakehouse.ops.quality_runs ORDER BY run_at DESC LIMIT 10
        """), use_container_width=True, hide_index=True)

st.divider()
st.caption(
    f"Trino at {TRINO_HOST}:{TRINO_PORT} · queries cached 60s · "
    f"rendered {date.today().isoformat()}"
)
