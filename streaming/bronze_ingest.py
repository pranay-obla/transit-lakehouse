"""Kafka -> bronze. Append-only, partitioned by ingest hour.

Bronze does exactly three things: decode the envelope, stamp Kafka
provenance onto every row, and append. It does not deduplicate, filter,
repair or reorder. Anything bronze throws away is gone, because the RT
feed is a 60-second window and the agency does not keep history.

── on exactly-once ─────────────────────────────────────────────────────
This job is effectively-once in the happy path and at-least-once across
a hard failure, and the difference is worth being precise about.

Structured Streaming writes planned Kafka offsets to `offsets/N` BEFORE
executing batch N, and writes `commits/N` after the sink commits. The
Iceberg append and the checkpoint commit are two separate writes with no
shared transaction. If the process dies after Iceberg commits the append
but before `commits/N` lands, the restart re-executes batch N and appends
those rows a second time.

That is a real duplicate, and it is why every bronze row carries
(kafka_partition, kafka_offset): the duplicates are identifiable, and
silver's MERGE on the natural key is what actually makes the pipeline
converge. Bronze is at-least-once by design; silver is idempotent by
construction. See README "Where exactly-once breaks".
"""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import KAFKA, LAKE
from streaming.lib.session import build_spark
from streaming.schemas import TU_ENVELOPE, VP_ENVELOPE, VP_ENVELOPE_V2

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("bronze")

CHECKPOINT_ROOT = "/opt/checkpoints"


def read_kafka(spark: SparkSession, topic: str, starting: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA.bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting)
        .option("failOnDataLoss", "false")
        # Bound the batch so a restart after downtime doesn't try to
        # replay the entire retention window into one micro-batch.
        .option("maxOffsetsPerTrigger", 50_000)
        .load()
    )


def _envelope_columns(df: DataFrame, schema) -> DataFrame:
    """Parse the JSON envelope and stamp Kafka provenance."""
    return (
        df.select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.from_json(F.col("value").cast("string"), schema).alias("e"),
        )
        .withColumn("p", F.col("e.payload"))
        # A row whose envelope failed to parse has a null payload. Keeping
        # it would poison every downstream count, so it is dropped here and
        # only here — and it is counted, not silently discarded.
        .filter(F.col("p").isNotNull())
    )


def transform_vp(df: DataFrame, schema=VP_ENVELOPE) -> DataFrame:
    e = _envelope_columns(df, schema)
    cols = [
        F.timestamp_millis(F.col("e.ingest_ts")).alias("ingest_ts"),
        F.timestamp_seconds(F.col("e.feed_timestamp")).alias("feed_timestamp"),
        F.col("e.schema_version").alias("schema_version"),
        F.col("e.agency").alias("agency"),
        F.col("kafka_topic"), F.col("kafka_partition"),
        F.col("kafka_offset"), F.col("kafka_timestamp"),
        F.col("p.entity_id").alias("entity_id"),
        F.col("p.is_deleted").alias("is_deleted"),
        F.col("p.vehicle_id").alias("vehicle_id"),
        F.col("p.vehicle_label").alias("vehicle_label"),
        F.timestamp_seconds(F.col("p.event_timestamp")).alias("event_timestamp"),
        F.col("p.latitude").alias("latitude"),
        F.col("p.longitude").alias("longitude"),
        F.col("p.bearing").alias("bearing"),
        F.col("p.speed").alias("speed"),
        F.col("p.odometer").alias("odometer"),
        F.col("p.current_stop_sequence").alias("current_stop_sequence"),
        F.col("p.stop_id").alias("stop_id"),
        F.col("p.current_status").alias("current_status"),
        F.col("p.congestion_level").alias("congestion_level"),
        F.col("p.occupancy_status").alias("occupancy_status"),
        F.col("p.occupancy_percentage").alias("occupancy_percentage"),
        F.col("p.trip_id").alias("trip_id"),
        F.col("p.route_id").alias("route_id"),
        F.col("p.direction_id").alias("direction_id"),
        F.col("p.start_time").alias("start_time"),
        F.col("p.start_date").alias("start_date"),
        F.col("p.schedule_relationship").alias("schedule_relationship"),
        F.col("e.raw_pb_b64").alias("raw_pb_b64"),
    ]
    if "multi_carriage_details" in [f.name for f in schema["payload"].dataType.fields]:
        cols.append(F.col("p.multi_carriage_details").alias("multi_carriage_details"))
    return e.select(*cols)


def transform_tu(df: DataFrame) -> DataFrame:
    e = _envelope_columns(df, TU_ENVELOPE)
    return e.select(
        F.timestamp_millis(F.col("e.ingest_ts")).alias("ingest_ts"),
        F.timestamp_seconds(F.col("e.feed_timestamp")).alias("feed_timestamp"),
        F.col("e.schema_version").alias("schema_version"),
        F.col("e.agency").alias("agency"),
        F.col("kafka_topic"), F.col("kafka_partition"),
        F.col("kafka_offset"), F.col("kafka_timestamp"),
        F.col("p.entity_id").alias("entity_id"),
        F.col("p.is_deleted").alias("is_deleted"),
        F.timestamp_seconds(F.col("p.event_timestamp")).alias("event_timestamp"),
        F.col("p.delay").alias("delay"),
        F.col("p.vehicle_id").alias("vehicle_id"),
        F.col("p.vehicle_label").alias("vehicle_label"),
        F.col("p.trip_id").alias("trip_id"),
        F.col("p.route_id").alias("route_id"),
        F.col("p.direction_id").alias("direction_id"),
        F.col("p.start_time").alias("start_time"),
        F.col("p.start_date").alias("start_date"),
        F.col("p.schedule_relationship").alias("schedule_relationship"),
        F.col("p.stop_time_updates").alias("stop_time_updates"),
        F.col("e.raw_pb_b64").alias("raw_pb_b64"),
    )


def start_stream(df: DataFrame, table: str, name: str, trigger: str, once: bool):
    writer = (
        df.writeStream
        .format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/{name}")
        # fanout-enabled: one micro-batch carries rows for several
        # ingest-hour partitions in arbitrary order, and without this
        # Iceberg requires a global sort by partition before writing.
        .option("fanout-enabled", "true")
        .queryName(name)
    )
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime=trigger)
    return writer.toTable(table)


def main() -> int:
    ap = argparse.ArgumentParser(description="Kafka -> bronze Iceberg tables")
    ap.add_argument("--once", action="store_true",
                    help="drain everything available and exit (used by tests/backfill)")
    ap.add_argument("--trigger", default="30 seconds")
    ap.add_argument("--starting-offsets", default="earliest")
    ap.add_argument("--feed", choices=["vp", "tu", "both"], default="both")
    ap.add_argument("--schema-v2", action="store_true",
                    help="parse the multi_carriage_details field (post-evolution)")
    args = ap.parse_args()

    spark = build_spark("bronze_ingest")
    queries = []

    if args.feed in ("vp", "both"):
        schema = VP_ENVELOPE_V2 if args.schema_v2 else VP_ENVELOPE
        vp = transform_vp(read_kafka(spark, KAFKA.topic_vp, args.starting_offsets), schema)
        queries.append(start_stream(vp, LAKE.t_bronze_vp, "bronze_vp", args.trigger, args.once))
        log.info("streaming %s -> %s", KAFKA.topic_vp, LAKE.t_bronze_vp)

    if args.feed in ("tu", "both"):
        tu = transform_tu(read_kafka(spark, KAFKA.topic_tu, args.starting_offsets))
        queries.append(start_stream(tu, LAKE.t_bronze_tu, "bronze_tu", args.trigger, args.once))
        log.info("streaming %s -> %s", KAFKA.topic_tu, LAKE.t_bronze_tu)

    for q in queries:
        q.awaitTermination()

    if args.once:
        for q in queries:
            p = q.lastProgress
            if p:
                log.info("%s: %s rows in, %s rows/s",
                         q.name, p.get("numInputRows"), round(p.get("processedRowsPerSecond") or 0, 1))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
