"""Spark schemas for the Kafka envelopes.

Declared explicitly rather than inferred. Schema inference on a streaming
source samples whatever happens to be in the first batch, which means a
field that is null across one poll silently changes type between runs.
"""
from __future__ import annotations

from pyspark.sql.types import (
    ArrayType, BooleanType, DoubleType, FloatType, IntegerType,
    LongType, StringType, StructField, StructType,
)

# ── vehicle positions ───────────────────────────────────────────────────
VP_PAYLOAD = StructType([
    StructField("entity_id", StringType()),
    StructField("is_deleted", BooleanType()),
    StructField("feed_timestamp", LongType()),
    StructField("vehicle_id", StringType()),
    StructField("vehicle_label", StringType()),
    StructField("event_timestamp", LongType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("bearing", FloatType()),
    StructField("speed", FloatType()),
    StructField("odometer", DoubleType()),
    StructField("current_stop_sequence", IntegerType()),
    StructField("stop_id", StringType()),
    StructField("current_status", StringType()),
    StructField("congestion_level", IntegerType()),
    StructField("occupancy_status", StringType()),
    StructField("occupancy_percentage", IntegerType()),
    StructField("trip_id", StringType()),
    StructField("route_id", StringType()),
    StructField("direction_id", IntegerType()),
    StructField("start_time", StringType()),
    StructField("start_date", StringType()),
    StructField("schedule_relationship", StringType()),
])

# Added by the schema-evolution walkthrough (docs/schema-evolution.md).
# Parsing it is harmless before the producer emits it: absent fields read
# as null, which is the whole point of the exercise.
CARRIAGE_DETAILS = ArrayType(StructType([
    StructField("id", StringType()),
    StructField("label", StringType()),
    StructField("carriage_sequence", IntegerType()),
    StructField("occupancy_status", StringType()),
    StructField("occupancy_percentage", IntegerType()),
]))

VP_PAYLOAD_V2 = StructType(VP_PAYLOAD.fields + [
    StructField("multi_carriage_details", CARRIAGE_DETAILS),
])

# ── trip updates ────────────────────────────────────────────────────────
STOP_TIME_UPDATE = StructType([
    StructField("stop_sequence", IntegerType()),
    StructField("stop_id", StringType()),
    StructField("arrival_time", LongType()),
    StructField("arrival_delay", IntegerType()),
    StructField("arrival_uncertainty", IntegerType()),
    StructField("departure_time", LongType()),
    StructField("departure_delay", IntegerType()),
    StructField("departure_uncertainty", IntegerType()),
    StructField("schedule_relationship", StringType()),
])

TU_PAYLOAD = StructType([
    StructField("entity_id", StringType()),
    StructField("is_deleted", BooleanType()),
    StructField("feed_timestamp", LongType()),
    StructField("event_timestamp", LongType()),
    StructField("delay", IntegerType()),
    StructField("vehicle_id", StringType()),
    StructField("vehicle_label", StringType()),
    StructField("trip_id", StringType()),
    StructField("route_id", StringType()),
    StructField("direction_id", IntegerType()),
    StructField("start_time", StringType()),
    StructField("start_date", StringType()),
    StructField("schedule_relationship", StringType()),
    StructField("stop_time_updates", ArrayType(STOP_TIME_UPDATE)),
])


def envelope(payload_schema: StructType) -> StructType:
    """The producer's outer envelope wrapping a decoded payload."""
    return StructType([
        StructField("schema_version", IntegerType()),
        StructField("feed", StringType()),
        StructField("agency", StringType()),
        StructField("ingest_ts", LongType()),
        StructField("feed_timestamp", LongType()),
        StructField("raw_pb_b64", StringType()),
        StructField("payload", payload_schema),
    ])


VP_ENVELOPE = envelope(VP_PAYLOAD)
VP_ENVELOPE_V2 = envelope(VP_PAYLOAD_V2)
TU_ENVELOPE = envelope(TU_PAYLOAD)
