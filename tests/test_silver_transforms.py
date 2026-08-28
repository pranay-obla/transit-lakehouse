"""Tests for the silver transform logic.

These are the rules that decide what the numbers mean, so they are tested
on hand-built frames where the expected answer is known by inspection
rather than on live data where it is not.
"""
from __future__ import annotations

from datetime import datetime, timedelta

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import Row  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from streaming.silver_dedup_join import (  # noqa: E402
    deduplicate,
    flag_staleness,
    haversine_m,
    split_late,
)

T0 = datetime(2026, 8, 27, 12, 0, 0)


def _vp(spark, rows):
    return spark.createDataFrame([Row(**r) for r in rows])


# ── dedup ───────────────────────────────────────────────────────────────
def test_dedup_keeps_latest_ingest(spark):
    df = _vp(spark, [
        {"vehicle_id": "v1", "event_timestamp": T0, "ingest_ts": T0, "kafka_offset": 1, "speed": 1.0},
        # same instant re-reported later with a corrected speed: the later
        # ingest must win
        {"vehicle_id": "v1", "event_timestamp": T0, "ingest_ts": T0 + timedelta(seconds=30),
         "kafka_offset": 2, "speed": 9.0},
        {"vehicle_id": "v2", "event_timestamp": T0, "ingest_ts": T0, "kafka_offset": 3, "speed": 2.0},
    ])
    out = {r["vehicle_id"]: r["speed"] for r in deduplicate(df).collect()}
    assert out == {"v1": 9.0, "v2": 2.0}


def test_dedup_drops_rows_without_a_key(spark):
    """A row with no vehicle_id or no event_timestamp cannot be
    deduplicated or merged, so it must not reach silver."""
    df = _vp(spark, [
        {"vehicle_id": None, "event_timestamp": T0, "ingest_ts": T0, "kafka_offset": 1, "speed": 1.0},
        {"vehicle_id": "v1", "event_timestamp": None, "ingest_ts": T0, "kafka_offset": 2, "speed": 1.0},
        {"vehicle_id": "v1", "event_timestamp": T0, "ingest_ts": T0, "kafka_offset": 3, "speed": 1.0},
    ])
    assert deduplicate(df).count() == 1


# ── lateness ────────────────────────────────────────────────────────────
def test_lateness_is_arrival_lag_not_batch_relative(spark):
    """Lateness must not depend on how much data is in the batch.

    The batch-relative definition marked ~80% of a two-hour replay late
    purely because the batch outspanned the watermark. Arrival lag means
    the same thing at any batch size.
    """
    rows = [
        # arrived 1 minute after it happened -> on time
        {"vehicle_id": "v1", "event_timestamp": T0, "ingest_ts": T0 + timedelta(minutes=1)},
        # arrived 45 minutes after it happened -> late
        {"vehicle_id": "v2", "event_timestamp": T0, "ingest_ts": T0 + timedelta(minutes=45)},
        # an old event that arrived promptly is NOT late
        {"vehicle_id": "v3", "event_timestamp": T0 - timedelta(hours=3),
         "ingest_ts": T0 - timedelta(hours=3) + timedelta(seconds=20)},
    ]
    on_time, late = split_late(_vp(spark, rows), watermark_minutes=10)
    assert sorted(r["vehicle_id"] for r in on_time.collect()) == ["v1", "v3"]
    assert [r["vehicle_id"] for r in late.collect()] == ["v2"]


def test_lateness_invariant_to_batch_span(spark):
    """Same rows, evaluated alone or inside a wide batch -> same verdict."""
    narrow = [{"vehicle_id": "v1", "event_timestamp": T0, "ingest_ts": T0 + timedelta(minutes=1)}]
    wide = narrow + [
        {"vehicle_id": "v9", "event_timestamp": T0 + timedelta(hours=6),
         "ingest_ts": T0 + timedelta(hours=6, seconds=5)},
    ]
    _, late_narrow = split_late(_vp(spark, narrow), 10)
    _, late_wide = split_late(_vp(spark, wide), 10)
    assert late_narrow.count() == 0
    assert late_wide.count() == 0


# ── geo ─────────────────────────────────────────────────────────────────
def test_haversine_known_distance(spark):
    """Park Street to Harvard is ~4.0 km as the crow flies."""
    df = spark.createDataFrame([Row(a=42.3564, b=-71.0624, c=42.3736, d=-71.1190)])
    metres = df.select(haversine_m(F.col("a"), F.col("b"), F.col("c"), F.col("d")).alias("m")) \
                .collect()[0]["m"]
    assert 4500 < metres < 5200, metres


def test_haversine_zero_for_identical_points(spark):
    df = spark.createDataFrame([Row(a=42.3564, b=-71.0624)])
    metres = df.select(haversine_m(F.col("a"), F.col("b"), F.col("a"), F.col("b")).alias("m")) \
                .collect()[0]["m"]
    assert metres == pytest.approx(0.0, abs=1e-6)


# ── staleness ───────────────────────────────────────────────────────────
def test_staleness_measures_the_feed_not_the_pipeline(spark):
    df = _vp(spark, [
        # vehicle reported 5s before the agency published -> fresh
        {"vehicle_id": "v1", "event_timestamp": T0, "feed_timestamp": T0 + timedelta(seconds=5)},
        # vehicle reported 20 minutes before publication -> stale
        {"vehicle_id": "v2", "event_timestamp": T0, "feed_timestamp": T0 + timedelta(minutes=20)},
    ])
    out = {r["vehicle_id"]: (r["is_stale"], r["staleness_seconds"])
           for r in flag_staleness(df).collect()}
    assert out["v1"] == (False, 5)
    assert out["v2"] == (True, 1200)


def test_staleness_null_feed_timestamp_is_not_stale(spark):
    """Unknown must not silently become True.

    Built with an explicit schema: a column that is null in every row has
    no inferrable type, and Spark refuses to guess.
    """
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    schema = StructType([
        StructField("vehicle_id", StringType()),
        StructField("event_timestamp", TimestampType()),
        StructField("feed_timestamp", TimestampType()),
    ])
    df = spark.createDataFrame([("v1", T0, None)], schema)
    row = flag_staleness(df).collect()[0]
    assert row["is_stale"] is False
    assert row["staleness_seconds"] is None
