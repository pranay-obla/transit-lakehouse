"""Shared fixtures.

The protobuf fixtures under tests/fixtures/ are real captured feed bytes,
so the decoder tests exercise the actual wire format without needing the
network. Regenerate them with scripts/capture_fixtures.sh.
"""
from __future__ import annotations

import pathlib

import pytest

FIXTURES = pathlib.Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def vp_bytes() -> bytes:
    return (FIXTURES / "vehicle_positions.pb").read_bytes()


@pytest.fixture(scope="session")
def tu_bytes() -> bytes:
    return (FIXTURES / "trip_updates.pb").read_bytes()


@pytest.fixture(scope="session")
def spark():
    """A local SparkSession without the Iceberg catalog.

    The transform functions under test are pure DataFrame logic, so they
    do not need a catalog -- and not wiring one keeps these tests
    runnable without MinIO or Nessie being up.
    """
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder
        .appName("tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
