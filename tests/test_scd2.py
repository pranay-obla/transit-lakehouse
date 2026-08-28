"""SCD Type 2 staging logic.

The dimension invariants themselves (no overlapping windows, one current
row per key) are asserted in dbt against the real tables. What is tested
here is the piece those invariants depend on: change detection.
"""
from __future__ import annotations

from datetime import date

import pytest

pytest.importorskip("pyspark")
from pyspark.sql.types import StringType, StructField, StructType  # noqa: E402

from ingest.static_gtfs_loader import SPECS, FeedRelease, stage  # noqa: E402

REL = FeedRelease(feed_version="v-test", start_date=date(2026, 8, 10),
                  end_date=date(2026, 8, 11), url="http://example/x.zip")


def _routes(spark, rows):
    """Build a routes frame with an explicit all-string schema.

    All strings because that is exactly how read_gtfs_table hands GTFS to
    stage() -- and because a column that is null in every test row has no
    inferrable type, which Spark refuses to guess at.
    """
    cols = list(rows[0].keys())
    schema = StructType([StructField(c, StringType()) for c in cols])
    return spark.createDataFrame([tuple(r[c] for c in cols) for r in rows], schema)


def test_row_hash_is_stable_across_runs(spark):
    """An unstable hash invents version history out of nothing."""
    rows = [{"route_id": "1", "route_short_name": "1", "route_long_name": "Harvard",
             "route_type": "3", "route_desc": "Key Bus", "agency_id": "1",
             "route_url": None, "route_color": "FFC72C", "route_text_color": "000000",
             "route_sort_order": "50001"}]
    a = stage(_routes(spark, rows), SPECS["routes"], REL).collect()[0]["row_hash"]
    b = stage(_routes(spark, rows), SPECS["routes"], REL).collect()[0]["row_hash"]
    assert a == b


def test_row_hash_changes_when_any_tracked_attribute_changes(spark):
    base = {"route_id": "1", "route_short_name": "1", "route_long_name": "Harvard",
            "route_type": "3", "route_desc": "Key Bus", "agency_id": "1",
            "route_url": None, "route_color": "FFC72C", "route_text_color": "000000",
            "route_sort_order": "50001"}
    changed = dict(base, route_sort_order="50002")
    h1 = stage(_routes(spark, [base]), SPECS["routes"], REL).collect()[0]["row_hash"]
    h2 = stage(_routes(spark, [changed]), SPECS["routes"], REL).collect()[0]["row_hash"]
    assert h1 != h2


def test_row_hash_resists_field_boundary_collisions(spark):
    """("ab", "c") and ("a", "bc") must not hash alike.

    A naive concat would collide here, silently merging two genuinely
    different route definitions into one version.
    """
    r1 = {"route_id": "1", "route_short_name": "ab", "route_long_name": "c",
          "route_type": "3", "route_desc": None, "agency_id": None, "route_url": None,
          "route_color": None, "route_text_color": None, "route_sort_order": None}
    r2 = dict(r1, route_short_name="a", route_long_name="bc")
    h1 = stage(_routes(spark, [r1]), SPECS["routes"], REL).collect()[0]["row_hash"]
    h2 = stage(_routes(spark, [r2]), SPECS["routes"], REL).collect()[0]["row_hash"]
    assert h1 != h2


def test_null_and_empty_are_distinguishable(spark):
    r1 = {"route_id": "1", "route_short_name": None, "route_long_name": "x",
          "route_type": "3", "route_desc": None, "agency_id": None, "route_url": None,
          "route_color": None, "route_text_color": None, "route_sort_order": None}
    r2 = dict(r1, route_short_name="")
    h1 = stage(_routes(spark, [r1]), SPECS["routes"], REL).collect()[0]["row_hash"]
    h2 = stage(_routes(spark, [r2]), SPECS["routes"], REL).collect()[0]["row_hash"]
    assert h1 != h2


def test_stage_stamps_open_validity_window(spark):
    rows = [{"route_id": "1", "route_short_name": "1", "route_long_name": "x",
             "route_type": "3", "route_desc": None, "agency_id": None, "route_url": None,
             "route_color": None, "route_text_color": None, "route_sort_order": None}]
    row = stage(_routes(spark, rows), SPECS["routes"], REL).collect()[0]
    assert row["valid_from"] == REL.start_date
    assert row["valid_to"] is None     # open until a successor closes it
    assert row["is_current"] is True
    assert row["feed_version"] == "v-test"


def test_stage_deduplicates_on_the_natural_key(spark):
    """A GTFS file with a repeated id must not produce two current rows."""
    rows = [
        {"route_id": "1", "route_short_name": "a", "route_long_name": "x",
         "route_type": "3", "route_desc": None, "agency_id": None, "route_url": None,
         "route_color": None, "route_text_color": None, "route_sort_order": None},
        {"route_id": "1", "route_short_name": "b", "route_long_name": "y",
         "route_type": "3", "route_desc": None, "agency_id": None, "route_url": None,
         "route_color": None, "route_text_color": None, "route_sort_order": None},
    ]
    assert stage(_routes(spark, rows), SPECS["routes"], REL).count() == 1
