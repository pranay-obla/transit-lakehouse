"""Bronze -> silver: deduplicate, watermark, flag, and join as-of.

Four things happen here, in this order, and the order matters.

1. DEDUPLICATE on (vehicle_id, event_timestamp).
   The producer re-reports vehicles that have not moved — measured at
   3-19% of a batch depending on time of day. The dedup keeps the row
   with the highest ingest_ts, so a later correction wins over the
   first sighting of the same instant.

2. WATERMARK and side-output.
   Anything older than `watermark = max(event_timestamp) - N minutes`
   is written to silver.late_events before being merged. See the note on
   the watermark trade-off below — this pipeline accepts late data
   rather than dropping it, and records what was late.

3. FLAG bad GPS. Never drop it.
   A vehicle that implies >45 m/s between consecutive pings has drifted
   or teleported. Dropping it would silently shrink the denominator of
   every coverage metric and hide a real feed problem. It is labelled
   with the reason and the implied speed, and gold decides what to
   exclude — a decision that stays visible in SQL instead of buried in
   a Spark job.

4. JOIN AS-OF against the SCD2 dimensions.
   Routes/stops/trips are resolved against the schedule version in force
   on the event's own service date, not today's.

── on the watermark trade-off ──────────────────────────────────────────
A watermark buys bounded state by declaring a point past which late data
is refused. That is the right call for a stateful streaming aggregation,
where unbounded lookback means unbounded memory.

This job upserts with MERGE rather than aggregating, so its state is the
table, not the JVM heap — which means it *can* accept a late event
correctly, and refusing one would be throwing away good data for no
benefit. So the watermark here does not gate correctness; it classifies.
Events beyond it are recorded in `silver.late_events` with their
lateness, and still merged. The cost is that a MERGE may touch an older
partition, which is why the merge condition carries an explicit
event_timestamp range to keep partition pruning alive.
"""
from __future__ import annotations

import argparse
import logging
from datetime import timedelta
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.config import LAKE, PIPELINE
from streaming.lib.session import build_spark
from streaming.lib.tables import align_to_table

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("silver")

CHECKPOINT_ROOT = "/opt/checkpoints"
FAR_FUTURE = "DATE '9999-12-31'"


# ── geo ─────────────────────────────────────────────────────────────────
def haversine_m(lat1, lon1, lat2, lon2):
    """Great-circle distance in metres as a Column expression."""
    r = F.lit(6371000.0)
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dp = F.radians(lat2 - lat1)
    dl = F.radians(lon2 - lon1)
    a = F.sin(dp / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dl / 2) ** 2
    return r * 2 * F.asin(F.sqrt(F.least(a, F.lit(1.0))))


# ── steps ───────────────────────────────────────────────────────────────
def deduplicate(df: DataFrame) -> DataFrame:
    """One row per (vehicle_id, event_timestamp); latest ingest wins."""
    w = Window.partitionBy("vehicle_id", "event_timestamp").orderBy(
        F.col("ingest_ts").desc(), F.col("kafka_offset").desc()
    )
    return (
        df.filter(F.col("vehicle_id").isNotNull() & F.col("event_timestamp").isNotNull())
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def prior_positions(spark: SparkSession, batch: DataFrame, lookback_hours: int = 3) -> DataFrame:
    """Last known position per vehicle from silver, just before this batch.

    Without this, the lag() below only sees within-batch history and the
    first ping of every vehicle in every batch looks like a teleport.
    """
    bounds = batch.select(
        F.min("event_timestamp").alias("lo"), F.max("event_timestamp").alias("hi")
    ).collect()[0]
    if bounds["lo"] is None:
        return batch.limit(0).select("vehicle_id", "event_timestamp", "latitude", "longitude")

    lo = bounds["lo"] - timedelta(hours=lookback_hours)
    try:
        existing = spark.table(LAKE.t_silver_vp)
    except Exception:
        return batch.limit(0).select("vehicle_id", "event_timestamp", "latitude", "longitude")

    w = Window.partitionBy("vehicle_id").orderBy(F.col("event_timestamp").desc())
    return (
        existing
        .filter((F.col("event_timestamp") >= F.lit(lo)) & (F.col("event_timestamp") < F.lit(bounds["lo"])))
        .select("vehicle_id", "event_timestamp", "latitude", "longitude")
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def flag_gps(spark: SparkSession, batch: DataFrame) -> DataFrame:
    """Attach movement metrics and GPS quality flags. Drops nothing."""
    lat_min, lon_min, lat_max, lon_max = PIPELINE.service_area_bbox

    prior = prior_positions(spark, batch).withColumn("_is_prior", F.lit(True))
    combined = batch.withColumn("_is_prior", F.lit(False)).unionByName(
        prior, allowMissingColumns=True
    )

    w = Window.partitionBy("vehicle_id").orderBy("event_timestamp")
    enriched = (
        combined
        .withColumn("_plat", F.lag("latitude").over(w))
        .withColumn("_plon", F.lag("longitude").over(w))
        .withColumn("_pts", F.lag("event_timestamp").over(w))
        .filter(~F.col("_is_prior"))
        .withColumn("dist_from_prev_m",
                    F.when(F.col("_plat").isNotNull(),
                           haversine_m(F.col("_plat"), F.col("_plon"),
                                       F.col("latitude"), F.col("longitude"))))
        .withColumn("secs_from_prev",
                    F.when(F.col("_pts").isNotNull(),
                           F.col("event_timestamp").cast("long") - F.col("_pts").cast("long")))
        .withColumn(
            "implied_speed_mps",
            # A repeated timestamp implies no elapsed time; dividing by it
            # would produce infinity and poison every downstream average.
            F.when(F.col("secs_from_prev") > 0,
                   F.col("dist_from_prev_m") / F.col("secs_from_prev")))
    )

    outside = (
        F.col("latitude").isNull() | F.col("longitude").isNull()
        | ~F.col("latitude").between(lat_min, lat_max)
        | ~F.col("longitude").between(lon_min, lon_max)
    )
    null_island = (F.col("latitude") == 0) & (F.col("longitude") == 0)
    teleport = F.col("implied_speed_mps") > PIPELINE.gps_max_implied_speed_mps

    return (
        enriched
        .withColumn("is_outside_service_area", outside)
        .withColumn(
            "gps_outlier_reason",
            F.when(null_island, F.lit("null_island"))
             .when(F.col("latitude").isNull() | F.col("longitude").isNull(), F.lit("missing_position"))
             .when(outside, F.lit("outside_service_area"))
             .when(teleport, F.lit("implied_speed_exceeds_threshold")))
        .withColumn("is_gps_outlier", F.col("gps_outlier_reason").isNotNull())
        .drop("_plat", "_plon", "_pts", "_is_prior")
    )


def flag_staleness(df: DataFrame) -> DataFrame:
    """How old the vehicle's own report was when the agency published it.

    This is a property of the feed, not of our pipeline: the agency
    publishes a snapshot at feed_timestamp containing vehicle reports of
    varying age. Distinguishing the two is what lets the quality gate
    blame the right party when freshness degrades.
    """
    staleness = F.col("feed_timestamp").cast("long") - F.col("event_timestamp").cast("long")
    return (
        df.withColumn("staleness_seconds", F.when(F.col("feed_timestamp").isNotNull(), staleness))
          .withColumn("is_stale", F.coalesce(staleness > PIPELINE.stale_threshold_seconds, F.lit(False)))
    )


def agency_timezone(spark: SparkSession) -> str:
    """The agency's own timezone, as read from agency.txt at load time.

    Stored in gtfs_feed_versions by the static loader. Falls back to the
    configured zone only when the static feed has not been loaded, since
    a hardcoded zone is right until the repo is pointed somewhere else.
    """
    try:
        row = spark.sql(f"""
            SELECT agency_timezone FROM {LAKE.t_feed_versions}
            WHERE agency_timezone IS NOT NULL
            ORDER BY feed_start_date DESC LIMIT 1
        """).first()
    except Exception:  # noqa: BLE001 — table may not exist on a cold catalog
        row = None
    return (row["agency_timezone"] if row else None) or PIPELINE.fallback_timezone


def service_date_col(tz: str):
    """The service day an event belongs to.

    GTFS-RT `trip.start_date` *is* the service day, so it wins whenever
    the feed supplies it — which is also what keeps a trip running past
    midnight on the day it started.

    The fallback used to be `to_date(event_timestamp)`, which is the UTC
    calendar date. Boston is UTC-4, so every event between 20:00 and
    midnight local was filed under the *next* service date and joined to
    the next release's route definitions. It affected 36 of 26,143 rows
    (0.14%) — only the entities where the feed omitted `start_date` —
    which is exactly how a timezone bug survives: too small to notice,
    never zero, and wrong in the one direction nobody checks.
    """
    return F.coalesce(
        F.to_date(F.col("start_date"), "yyyyMMdd"),
        F.to_date(F.from_utc_timestamp(F.col("event_timestamp"), tz)),
    )


def join_dimensions(spark: SparkSession, df: DataFrame) -> DataFrame:
    """As-of join to the SCD2 dimensions on the event's service date."""
    df = df.withColumn("service_date", service_date_col(agency_timezone(spark)))
    df.createOrReplaceTempView("silver_batch")

    return spark.sql(f"""
        SELECT
            b.*,
            r.route_short_name, r.route_long_name, r.route_type, r.route_desc,
            s.stop_name, s.stop_lat, s.stop_lon,
            coalesce(r.feed_version, s.feed_version, t.feed_version) AS dim_feed_version,
            (t.trip_id IS NOT NULL)                                   AS trip_in_schedule
        FROM silver_batch b
        LEFT JOIN {LAKE.t_dim_routes} r
               ON b.route_id = r.route_id
              AND b.service_date >= r.valid_from
              AND b.service_date <= coalesce(r.valid_to, {FAR_FUTURE})
        LEFT JOIN {LAKE.t_dim_stops} s
               ON b.stop_id = s.stop_id
              AND b.service_date >= s.valid_from
              AND b.service_date <= coalesce(s.valid_to, {FAR_FUTURE})
        LEFT JOIN {LAKE.t_dim_trips} t
               ON b.trip_id = t.trip_id
              AND b.service_date >= t.valid_from
              AND b.service_date <= coalesce(t.valid_to, {FAR_FUTURE})
    """)


def split_late(df: DataFrame, watermark_minutes: int):
    """Return (on_time, late). Late rows are recorded, never dropped.

    Lateness is arrival lag — `ingest_ts - event_timestamp` — not
    distance from the maximum timestamp in the current batch. The
    batch-relative definition is not invariant: replaying two hours of
    bronze in one go would mark ~80% of it "late" purely because the
    batch happens to span more than the watermark, which says nothing
    about the data. Arrival lag means the same thing in a 30-second
    micro-batch and in a full-day backfill: this event reached us N
    seconds after it happened, so any window that had already closed for
    its timestamp missed it.
    """
    lag_s = F.col("ingest_ts").cast("long") - F.col("event_timestamp").cast("long")
    df = df.withColumn("_lateness_s", lag_s)
    threshold = watermark_minutes * 60
    return (
        df.filter(F.coalesce(F.col("_lateness_s"), F.lit(0)) <= threshold).drop("_lateness_s"),
        df.filter(F.col("_lateness_s") > threshold),
    )


def write_late(spark: SparkSession, late: DataFrame) -> int:
    """Record late arrivals, keyed the same way silver is.

    This was an `append()`, which made the side-output table the one
    non-idempotent thing in the pipeline: replaying a bronze partition
    re-appended every late row it contained. After a handful of replays
    and proof runs the table held 480 rows for 70 distinct events, and
    the headline "X% of events arrived beyond the watermark" was
    counting the replays rather than the feed.

    A side-output table is still a table. It gets the same MERGE on the
    same natural key, so being late is recorded once however many times
    the partition is reprocessed.
    """
    n = late.count()
    if n == 0:
        return 0
    rows = late.select(
        "vehicle_id", "event_timestamp", "trip_id", "route_id",
        "latitude", "longitude", "current_status",
        F.col("_lateness_s").alias("lateness_seconds"),
        # the event-time frontier that had already passed when this landed
        (F.col("ingest_ts") - F.expr(f"INTERVAL {PIPELINE.watermark_minutes} MINUTES")).alias("watermark_at"),
        "ingest_ts", "kafka_partition", "kafka_offset",
        F.current_timestamp().alias("captured_at"),
    )
    staged = align_to_table(spark, rows, LAKE.t_late)
    staged.createOrReplaceTempView("late_stage")
    bounds = staged.select(
        F.min("event_timestamp").alias("lo"), F.max("event_timestamp").alias("hi")
    ).collect()[0]
    spark.sql(f"""
        MERGE INTO {LAKE.t_late} t
        USING late_stage s
           ON t.vehicle_id      = s.vehicle_id
          AND t.event_timestamp = s.event_timestamp
          AND t.event_timestamp BETWEEN TIMESTAMP '{bounds["lo"]}' AND TIMESTAMP '{bounds["hi"]}'
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    return n


# Columns excluded from the content hash: processed_at is the time we
# happened to run, and ingest/kafka provenance identifies the delivery,
# not the fact being recorded. Two deliveries of the same vehicle report
# are the same fact.
_HASH_EXCLUDED = {"processed_at", "content_hash", "ingest_ts", "kafka_partition", "kafka_offset"}


def add_content_hash(spark: SparkSession, df: DataFrame) -> DataFrame:
    cols = sorted(
        c for c in (f.name for f in spark.table(LAKE.t_silver_vp).schema.fields)
        if c not in _HASH_EXCLUDED
    )
    expr = F.concat_ws("\u001f", *[F.coalesce(F.col(c).cast("string"), F.lit("\u0000")) for c in cols])
    return df.withColumn("content_hash", F.sha2(expr, 256))


def merge_silver(spark: SparkSession, enriched: DataFrame) -> None:
    """Idempotent upsert keyed on (vehicle_id, event_timestamp)."""
    final = add_content_hash(spark, enriched).withColumn("processed_at", F.current_timestamp())
    staged = align_to_table(spark, final, LAKE.t_silver_vp)
    staged.createOrReplaceTempView("silver_stage")

    # Partition pruning: without an explicit range on the partition
    # column, MERGE scans every partition of the target to find matches.
    bounds = staged.select(
        F.min("event_timestamp").alias("lo"), F.max("event_timestamp").alias("hi")
    ).collect()[0]
    if bounds["lo"] is None:
        return
    lo, hi = bounds["lo"], bounds["hi"]

    spark.sql(f"""
        MERGE INTO {LAKE.t_silver_vp} t
        USING silver_stage s
           ON t.vehicle_id      = s.vehicle_id
          AND t.event_timestamp = s.event_timestamp
          AND t.event_timestamp BETWEEN TIMESTAMP '{lo}' AND TIMESTAMP '{hi}'
        WHEN MATCHED AND t.content_hash <> s.content_hash THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def process_batch(spark: SparkSession, batch: DataFrame, batch_id: Optional[int] = None) -> dict:
    """The whole silver transform for one micro-batch or one backfill slice."""
    raw_n = batch.count()
    if raw_n == 0:
        return {"raw": 0, "deduped": 0, "late": 0, "outliers": 0}

    deduped = deduplicate(batch).cache()
    dedup_n = deduped.count()

    _on_time, late = split_late(deduped, PIPELINE.watermark_minutes)
    late_n = write_late(spark, late)

    # Late rows are still merged; see the module docstring on why.
    enriched = join_dimensions(spark, flag_staleness(flag_gps(spark, deduped))).cache()
    outliers = enriched.filter(F.col("is_gps_outlier")).count()
    merge_silver(spark, enriched)

    stats = {"raw": raw_n, "deduped": dedup_n, "late": late_n, "outliers": outliers}
    log.info(
        "batch %s: %d raw -> %d deduped (%.1f%% dupes) | %d late | %d gps-flagged",
        batch_id if batch_id is not None else "-",
        raw_n, dedup_n, 100 * (raw_n - dedup_n) / raw_n if raw_n else 0, late_n, outliers,
    )
    deduped.unpersist()
    enriched.unpersist()
    return stats


# ── entry points ────────────────────────────────────────────────────────
def run_stream(spark: SparkSession, trigger: str, once: bool) -> None:
    stream = spark.readStream.format("iceberg").load(LAKE.t_bronze_vp)
    writer = (
        stream.writeStream
        .foreachBatch(lambda df, bid: process_batch(spark, df, bid))
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/silver_vp")
        .queryName("silver_vp")
    )
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime=trigger)
    writer.start().awaitTermination()


def run_batch(spark: SparkSession, date_str: str, hour: Optional[int]) -> dict:
    """Reprocess one bronze partition. Used by backfill and its proof."""
    df = spark.table(LAKE.t_bronze_vp).filter(F.to_date("ingest_ts") == F.lit(date_str))
    if hour is not None:
        df = df.filter(F.hour("ingest_ts") == hour)
    return process_batch(spark, df)


def main() -> int:
    ap = argparse.ArgumentParser(description="bronze -> silver")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--trigger", default="60 seconds")
    ap.add_argument("--batch-date", help="reprocess this ingest date instead of streaming")
    ap.add_argument("--hour", type=int)
    args = ap.parse_args()

    spark = build_spark("silver_dedup_join")
    if args.batch_date:
        run_batch(spark, args.batch_date, args.hour)
    else:
        run_stream(spark, args.trigger, args.once)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
