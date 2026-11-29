"""Streamlit dashboard over the lakehouse.

Deliberately leads with data quality rather than burying it. Every
operational number on this page is conditioned on how much of the feed
was usable, and a dashboard that shows on-time percentage without showing
that 5.6% of trips were not in the schedule is quietly lying.

It runs against either backend (see ``serving/backends.py``): Trino over
the live Iceberg tables when the stack is up, or DuckDB over the
committed Parquet snapshot when it is not. The queries are the same
either way — they live in ``serving/queries.py`` — and the banner at the
top says which one answered.
"""
from __future__ import annotations

import pandas as pd
import altair as alt
import streamlit as st

from serving import backends, queries

st.set_page_config(page_title="Transit Lakehouse", page_icon="🚊", layout="wide")


def _stretch() -> dict:
    """The "fill the container" argument, spelled for the Streamlit present.

    Streamlit 1.49 renamed ``use_container_width=True`` to ``width="stretch"``
    and deprecated the old spelling. This module is run unmodified by three
    different Streamlits — the pinned 1.67 in the container, whatever the
    reader has in a bare ``pip install``, and the older build stlite compiles
    to WebAssembly for site/dashboard.html — so it asks rather than assumes.
    Passing the wrong one is not a warning; older builds raise TypeError on
    ``width="stretch"`` because they expect an int.
    """
    try:
        major, minor = (int(p) for p in st.__version__.split(".")[:2])
    except (ValueError, AttributeError):
        return {"use_container_width": True}  # unparseable: prefer the old name
    return {"width": "stretch"} if (major, minor) >= (1, 49) else {"use_container_width": True}


STRETCH = _stretch()

# Streamlit's default metric row is cramped and its captions sit too far
# from their values to read as pairs. This is the whole of the styling.
st.markdown("""
<style>
  [data-testid="stMetricValue"] { font-size: 1.45rem; font-variant-numeric: tabular-nums; }
  [data-testid="stMetricLabel"] p { font-size: 0.78rem; opacity: 0.75; }
  .mode-live, .mode-snapshot {
      display: inline-block; padding: 0.12rem 0.55rem; border-radius: 999px;
      font-size: 0.74rem; font-weight: 600; letter-spacing: 0.03em;
      border: 1px solid currentColor;
  }
  .mode-live     { color: #15803d; }
  .mode-snapshot { color: #b45309; }
</style>
""", unsafe_allow_html=True)


@st.cache_resource
def backend() -> backends.Backend:
    return backends.resolve()


@st.cache_data(ttl=60, show_spinner=False)
def run(name: str) -> pd.DataFrame:
    """Run a named query from serving.queries.

    Keyed by name rather than by the query object so the cache survives a
    rerun, and so the SQL stays in exactly one place.
    """
    return backend().frame(getattr(queries, name))


def safe(name: str) -> pd.DataFrame:
    """Empty frame instead of a traceback for a table not built yet.

    A reviewer running this before `make dbt` should see an empty panel,
    not a stack trace.
    """
    try:
        return run(name)
    except Exception as exc:  # noqa: BLE001
        st.caption(f"not available — {str(exc)[:200]}")
        return pd.DataFrame()


# ── header ──────────────────────────────────────────────────────────────
try:
    be = backend()
except RuntimeError as exc:
    st.title("🚊 Transit Lakehouse")
    st.error(str(exc))
    st.stop()

st.title("🚊 Transit Lakehouse")

head_l, head_r = st.columns([5, 2])
with head_l:
    st.caption(
        "MBTA GTFS-realtime → Redpanda → Spark Structured Streaming → Iceberg on MinIO "
        "→ Trino. Every figure below is computed from the medallion tables, not from "
        "the live feed."
    )
with head_r:
    if be.kind == "live":
        st.markdown('<span class="mode-live">LIVE</span>', unsafe_allow_html=True)
        st.caption(be.label)
    else:
        m = be.manifest
        st.markdown('<span class="mode-snapshot">FROZEN SNAPSHOT</span>', unsafe_allow_html=True)
        st.caption(
            f"exported {m.get('exported_at', '?')} · "
            f"service dates {' → '.join(m.get('service_dates', []))} · "
            f"{m.get('total_kb', 0):.0f} KB of Parquet, queried by DuckDB"
        )

if be.kind == "snapshot":
    st.info(
        "**This is a frozen export, not a live feed.** The full pipeline needs "
        "Redpanda, Spark, MinIO, Nessie and Trino — about 7 GB of containers — so "
        "this backend serves a committed Parquet snapshot of the same gold "
        "tables through DuckDB. The SQL is identical; only the engine underneath "
        "it changed. `make up` runs the real thing.",
        icon="❄️",
    )

# ── pipeline ────────────────────────────────────────────────────────────
st.header("Pipeline")
counts = safe("LAYER_COUNTS")
if not counts.empty:
    cols = st.columns(len(counts))
    for col, (_, r) in zip(cols, counts.iterrows()):
        col.metric(r["tbl"], f"{int(r['row_count']):,}")
        col.caption(r["layer"])

# ── data quality first ──────────────────────────────────────────────────
st.header("Data quality")
st.caption(
    "GPS outliers are flagged, never dropped — gold decides what to exclude, in SQL "
    "that stays visible. Trips absent from the static schedule are overwhelmingly "
    "shuttles and ADDED trips, which is a real property of the feed rather than a "
    "defect in the pipeline."
)

dq = safe("DATA_QUALITY_DAILY")
if not dq.empty:
    # The *fullest* service date, not the most recent one. The window
    # ends mid-evening local, so the newest date is a sliver -- 1,062
    # events against 57,801 -- and putting its 99% off-schedule share up
    # as the headline says nothing true about the feed. Every date is in
    # the history table below, sliver included.
    latest = dq.loc[dq["total_events"].idxmax()]
    partials = len(dq) - 1
    c = st.columns(6)
    c[0].metric("events", f"{int(latest['total_events']):,}")
    c[1].metric("GPS outliers", f"{float(latest['gps_outlier_pct']):.3f}%")
    c[2].metric("stale", f"{float(latest['stale_pct']):.2f}%")
    c[3].metric("off-schedule trips", f"{float(latest['off_schedule_pct']):.2f}%")
    c[4].metric("late arrivals", f"{int(latest['late_events']):,}")
    c[5].metric("p95 arrival lag", f"{float(latest['p95_arrival_lag_seconds']):.0f}s")
    note = f"service date {latest['service_date']} — the fullest in this window"
    if partials:
        note += f"; {partials} other date(s) in the history below, including partial ones"
    st.caption(note)
    with st.expander("daily quality history"):
        st.dataframe(dq, **STRETCH, hide_index=True)

# ── on-time performance ─────────────────────────────────────────────────
st.header("On-time performance")
st.caption(
    "Measured against the schedule release in force on each trip's own service date "
    "(SCD Type 2), not against today's timetable. On time = between 1 minute early "
    "and 5 minutes late."
)

tot = safe("OTP_TOTALS")
if not tot.empty and tot.iloc[0]["arrivals"]:
    t = tot.iloc[0]
    c = st.columns(4)
    c[0].metric("observed arrivals", f"{int(t['arrivals']):,}")
    c[1].metric("on time", f"{float(t['on_time_pct']):.1f}%")
    c[2].metric("early", f"{int(t['early']):,}")
    c[3].metric("late", f"{int(t['late']):,}")
    st.caption(
        f"{int(t['on_time']):,} on time · {int(t['early']):,} early · "
        f"{int(t['late']):,} late"
    )

otp = safe("OTP_BY_ROUTE")
if not otp.empty:
    left, right = st.columns([3, 2])
    with left:
        # Altair rather than Plotly: Streamlit already depends on it, and
        # Plotly was an 18 MB wheel the in-browser build downloaded for
        # this one chart — the largest single item in its cold load.
        chart = (
            alt.Chart(otp)
            .mark_bar(cornerRadiusEnd=2)
            .encode(
                x=alt.X("on_time_pct:Q", title="on time %"),
                # :N, not :Q. Most MBTA route_ids look like integers (66,
                # 109, 15); a numeric axis stacks every bus at its numeric
                # position and drops Blue, Red and the Green branches off
                # the chart entirely.
                y=alt.Y("route_id:N", title=None, sort="-x"),
                color=alt.Color(
                    "on_time_pct:Q", legend=None,
                    scale=alt.Scale(scheme="redyellowgreen", domain=[0, 100]),
                ),
                tooltip=[
                    alt.Tooltip("route_id:N", title="route"),
                    alt.Tooltip("arrivals:Q"),
                    alt.Tooltip("on_time_pct:Q", title="on time %", format=".1f"),
                ],
            )
            .properties(height=620)
        )
        st.altair_chart(chart, **STRETCH)
    with right:
        st.dataframe(otp, **STRETCH, hide_index=True, height=620)

# ── headway and bunching ────────────────────────────────────────────────
st.header("Headway & bunching")
st.caption(
    "Bunching is measured relative to the local median headway for each "
    "stop/route/hour: a 3-minute gap is bunching on a 20-minute route and normal "
    "on the Red Line."
)

bt = safe("BUNCHING_TOTAL")
if not bt.empty and bt.iloc[0]["headways"]:
    b = bt.iloc[0]
    c = st.columns(3)
    c[0].metric("observed headways", f"{int(b['headways']):,}")
    c[1].metric("bunched", f"{int(b['bunched']):,}")
    c[2].metric("bunched share", f"{float(b['bunched_pct']):.1f}%")

col1, col2 = st.columns(2)
with col1:
    hw = safe("HEADWAY_WORST")
    if not hw.empty:
        st.caption("Least regular routes (headway coefficient of variation)")
        st.dataframe(hw, **STRETCH, hide_index=True)
with col2:
    bunch = safe("BUNCHING_WORST")
    if not bunch.empty:
        st.caption("Most bunched routes")
        st.dataframe(bunch, **STRETCH, hide_index=True)

# ── dwell ───────────────────────────────────────────────────────────────
st.header("Dwell time")
st.caption(
    "Inferred from consecutive STOPPED_AT reports, so resolution is bounded below "
    "by the ~20s poll interval. Single-ping visits are counted separately rather "
    "than averaged in as zero-second dwells."
)
dwell = safe("DWELL_TOP")
if not dwell.empty:
    st.dataframe(dwell, **STRETCH, hide_index=True)

# ── SCD2 + quarantine, the parts reviewers ask about ────────────────────
st.header("Schedule versions & quarantine")
c1, c2 = st.columns(2)
with c1:
    st.caption("Static GTFS releases loaded (SCD Type 2 source)")
    st.dataframe(safe("FEED_VERSIONS"), **STRETCH, hide_index=True)
    st.caption("Dimension versions — historical rows are real schedule drift")
    st.dataframe(safe("DIM_VERSIONS").drop(columns=["ord"], errors="ignore"),
                 **STRETCH, hide_index=True)
with c2:
    st.caption("Quarantined batches — withheld from silver, pipeline kept running")
    st.dataframe(safe("QUARANTINE"), **STRETCH, hide_index=True)
    st.caption("Recent quality gate runs")
    st.dataframe(safe("QUALITY_RUNS"), **STRETCH, hide_index=True)

# ── provenance ──────────────────────────────────────────────────────────
st.divider()
with st.expander("How this page is served"):
    st.markdown(f"""
The dashboard has two interchangeable backends and is currently using
**{be.kind}** — `{be.label}`.

| | live | snapshot |
|---|---|---|
| engine | Trino over Iceberg (MinIO + Nessie) | DuckDB over Parquet |
| data | whatever the pipeline has written | frozen at export time |
| needs | the container stack | nothing |

The SQL is written once, in `serving/queries.py`, in the subset both
engines accept. Two panels can't be portable — counting bronze rows needs
bronze, and counting dimension versions needs 94k rows of `dim_trips` —
so the export precomputes those two, from the same query text.

Select explicitly with `DASHBOARD_BACKEND=live|snapshot|auto`.
""")
    if be.kind == "snapshot":
        st.json(be.manifest, expanded=False)

st.caption(f"{be.label} · queries cached 60s")
