"""Every dashboard query must run against the committed snapshot.

This is the one test in the suite that exercises what the *deployed*
dashboard does, and it needs nothing but the repo: DuckDB over the
Parquet in ``serving/snapshot/``. No Docker, no Spark, no Trino — so it
runs in CI, where the SQL would otherwise go unchecked until someone
opened the hosted page.

What it catches is drift. The queries in ``serving/queries.py`` are
written in the subset Trino and DuckDB share; it is very easy to reach
for ``count_if`` or ``approx_percentile``, which Trino has and DuckDB
does not, and only find out in production. Comparing the two engines'
*answers* needs the stack up and lives in
``scripts/verify_snapshot.py``; this asserts the DuckDB half alone.
"""
from __future__ import annotations

import pathlib

import pytest

pytest.importorskip("duckdb")
pytest.importorskip("pandas")

from serving import backends, queries  # noqa: E402
from serving.queries import Query  # noqa: E402

SNAPSHOT = pathlib.Path(__file__).resolve().parents[1] / "serving" / "snapshot"
pytestmark = pytest.mark.skipif(
    not (SNAPSHOT / "manifest.json").exists(),
    reason="no snapshot committed; run `make export-snapshot`",
)

NAMED = sorted(
    n for n in dir(queries) if n.isupper() and isinstance(getattr(queries, n), Query)
)


@pytest.fixture(scope="module")
def snap():
    return backends.SnapshotBackend(SNAPSHOT)


def test_there_are_queries_to_check():
    assert len(NAMED) >= 10, NAMED


@pytest.mark.parametrize("name", NAMED)
def test_query_runs_on_duckdb(snap, name):
    df = snap.frame(getattr(queries, name))
    assert not df.empty, f"{name} returned no rows from the snapshot"


@pytest.mark.parametrize("name", NAMED)
def test_limit_queries_are_deterministic(name):
    """A LIMIT without a unique tiebreak returns a different top-N per engine.

    That is not hypothetical: OTP_BY_ROUTE ordered only by `arrivals desc`
    and the two engines disagreed on which 25 routes to show.
    """
    sql = getattr(queries, name).live.lower()
    if "limit" not in sql:
        pytest.skip("no limit")
    order = sql.rsplit("order by", 1)[-1]
    assert order.count(",") >= 1, f"{name}: `order by` before a LIMIT needs a tiebreak"


def test_manifest_declares_its_source(snap):
    m = snap.manifest
    assert m["tables"], m
    assert "not a live feed" in m["note"]
    for key in ("exported_at", "service_dates", "schedule_releases"):
        assert m.get(key), f"manifest missing {key}"
