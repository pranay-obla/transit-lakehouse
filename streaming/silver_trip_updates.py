"""Bronze trip updates -> silver stop predictions.

TripUpdates is the high-volume feed: ~2,100 trips carrying ~36,000
stop_time_updates in a single poll, and the overwhelming majority are
byte-identical to the poll before. Exploding every poll would write on
the order of 155M rows/day of almost entirely redundant predictions.

So bronze stores the array nested and this job explodes it, keeping one
row per (trip, service date, stop) holding the *latest* prediction, plus
a revision counter recording how many times that prediction moved before
it settled. Prediction churn is the interesting signal anyway: a stop
whose ETA was rewritten eleven times is a different operational story
from one predicted once and hit.

The MERGE key is (trip_id, start_date, stop_sequence), so this is
idempotent for the same reason silver.vehicle_positions is.
"""
from __future__ import annotations

import argparse
import logging
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.config import LAKE
from streaming.lib.session import build_spark
from streaming.lib.tables import align_to_table

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("silver_tu")

CHECKPOINT_ROOT = "/opt/checkpoints"
FAR_FUTURE = "DATE '9999-12-31'"


def explode_predictions(df: DataFrame) -> DataFrame:
    """One row per stop_time_update, with the trip context carried down."""
    return (
        df.filter(F.col("trip_id").isNotNull())
        .withColumn("stu", F.explode_outer("stop_time_updates"))
        .select(
            "trip_id", "start_date", "route_id", "direction_id", "vehicle_id",
            "event_timestamp", "ingest_ts",
            F.col("stu.stop_sequence").alias("stop_sequence"),
            F.col("stu.stop_id").alias("stop_id"),
            F.timestamp_seconds(F.col("stu.arrival_time")).alias("arrival_time"),
            F.col("stu.arrival_delay").alias("arrival_delay"),
            F.timestamp_seconds(F.col("stu.departure_time")).alias("departure_time"),
            F.col("stu.departure_delay").alias("departure_delay"),
            F.col("stu.schedule_relationship").alias("schedule_relationship"),
        )
        .filter(F.col("stop_sequence").isNotNull())
    )


def collapse_to_latest(df: DataFrame) -> DataFrame:
    """Keep the newest prediction per stop, and count how often it moved.

    The revision count is computed over *distinct predicted times* rather
    than over rows: the same unchanged prediction reappearing in twenty
    consecutive polls is not twenty revisions.
    """
    key = ["trip_id", "start_date", "stop_sequence"]
    revisions = (
        df.groupBy(*key)
        .agg(
            F.countDistinct(F.coalesce("arrival_time", "departure_time")).alias("prediction_revision"),
            F.min("ingest_ts").alias("first_predicted_at"),
        )
    )
    latest = Window.partitionBy(*key).orderBy(
        F.col("event_timestamp").desc_nulls_last(), F.col("ingest_ts").desc()
    )
    newest = (
        df.withColumn("_rn", F.row_number().over(latest))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return newest.join(revisions, on=key, how="left")


def join_dimensions(spark: SparkSession, df: DataFrame) -> DataFrame:
    df = df.withColumn(
        "service_date",
        F.coalesce(F.to_date(F.col("start_date"), "yyyyMMdd"), F.to_date(F.col("event_timestamp"))),
    )
    df.createOrReplaceTempView("tu_batch")
    return spark.sql(f"""
        SELECT b.*, s.stop_name, s.feed_version AS dim_feed_version
        FROM tu_batch b
        LEFT JOIN {LAKE.t_dim_stops} s
               ON b.stop_id = s.stop_id
              AND b.service_date >= s.valid_from
              AND b.service_date <= coalesce(s.valid_to, {FAR_FUTURE})
    """)


def merge_predictions(spark: SparkSession, enriched: DataFrame) -> None:
    final = enriched.withColumn("processed_at", F.current_timestamp())
    staged = align_to_table(spark, final, LAKE.t_silver_stu)
    staged.createOrReplaceTempView("tu_stage")

    bounds = staged.select(
        F.min("event_timestamp").alias("lo"), F.max("event_timestamp").alias("hi")
    ).collect()[0]
    if bounds["lo"] is None:
        return

    spark.sql(f"""
        MERGE INTO {LAKE.t_silver_stu} t
        USING tu_stage s
           ON t.trip_id       = s.trip_id
          AND t.stop_sequence = s.stop_sequence
          AND t.start_date <=> s.start_date
          AND t.event_timestamp BETWEEN TIMESTAMP '{bounds['lo']}' AND TIMESTAMP '{bounds['hi']}'
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def process_batch(spark: SparkSession, batch: DataFrame, batch_id: Optional[int] = None) -> dict:
    trips = batch.count()
    if trips == 0:
        return {"trips": 0, "exploded": 0, "collapsed": 0}

    exploded = explode_predictions(batch)
    n_exploded = exploded.count()
    collapsed = collapse_to_latest(exploded).cache()
    n_collapsed = collapsed.count()

    merge_predictions(spark, join_dimensions(spark, collapsed))
    log.info(
        "batch %s: %d trips -> %d stop predictions -> %d after collapse (%.1f%% redundant)",
        batch_id if batch_id is not None else "-", trips, n_exploded, n_collapsed,
        100 * (n_exploded - n_collapsed) / n_exploded if n_exploded else 0,
    )
    collapsed.unpersist()
    return {"trips": trips, "exploded": n_exploded, "collapsed": n_collapsed}


def run_batch(spark: SparkSession, date_str: str, hour: Optional[int]) -> dict:
    df = spark.table(LAKE.t_bronze_tu).filter(F.to_date("ingest_ts") == F.lit(date_str))
    if hour is not None:
        df = df.filter(F.hour("ingest_ts") == hour)
    return process_batch(spark, df)


def main() -> int:
    ap = argparse.ArgumentParser(description="bronze trip updates -> silver predictions")
    ap.add_argument("--batch-date")
    ap.add_argument("--hour", type=int)
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--trigger", default="120 seconds")
    args = ap.parse_args()

    spark = build_spark("silver_trip_updates")
    if args.batch_date:
        run_batch(spark, args.batch_date, args.hour)
    else:
        stream = spark.readStream.format("iceberg").load(LAKE.t_bronze_tu)
        writer = (
            stream.writeStream
            .foreachBatch(lambda df, bid: process_batch(spark, df, bid))
            .option("checkpointLocation", f"{CHECKPOINT_ROOT}/silver_tu")
            .queryName("silver_tu")
        )
        writer = writer.trigger(availableNow=True) if args.once \
            else writer.trigger(processingTime=args.trigger)
        writer.start().awaitTermination()
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
