"""Assert the two dashboard backends answer identically.

The deployed dashboard reads a frozen Parquet snapshot through DuckDB;
the local one reads live Iceberg through Trino. Both run the same SQL
from ``serving/queries.py``, which is only worth anything if it really
does produce the same numbers on both engines.

This compares every query positionally — same shape, same columns, same
values in the same order — because the dashboard renders rows in the
order they arrive. That strictness earned its keep immediately: it found
that ``order by arrivals desc limit 25`` with no tiebreak let the two
engines return a different top 25 among equal arrival counts, so the
hosted dashboard would have shown a different leaderboard than the
local one. Every LIMIT query now carries a deterministic tiebreak.

Needs the stack up and a snapshot exported:

    make up && make export-snapshot && make verify-snapshot
"""
from __future__ import annotations

import logging
import os

import pandas as pd

from serving import backends, queries
from serving.queries import Query

logging.basicConfig(level=logging.INFO, format="%(message)s")
log = logging.getLogger("verify-snapshot")

TOLERANCE = 1e-9


def all_queries() -> list[tuple[str, Query]]:
    return sorted(
        (n, getattr(queries, n))
        for n in dir(queries)
        if n.isupper() and isinstance(getattr(queries, n), Query)
    )


def compare(name: str, a: pd.DataFrame, b: pd.DataFrame) -> list[str]:
    if list(a.columns) != list(b.columns):
        return [f"{name}: columns differ — {list(a.columns)} vs {list(b.columns)}"]
    if a.shape != b.shape:
        return [f"{name}: shape differs — {a.shape} vs {b.shape}"]
    problems = []
    for col in a.columns:
        if pd.api.types.is_numeric_dtype(a[col]) and pd.api.types.is_numeric_dtype(b[col]):
            delta = (a[col].astype(float) - b[col].astype(float)).abs().max()
            if pd.notna(delta) and delta > TOLERANCE:
                problems.append(f"{name}.{col}: max delta {delta:g}")
        else:
            differing = (a[col].astype(str) != b[col].astype(str)).sum()
            if differing:
                problems.append(f"{name}.{col}: {differing} of {len(a)} values differ")
    return problems


def main() -> int:
    live = backends.TrinoBackend(os.getenv("TRINO_HOST", "localhost"),
                                 int(os.getenv("TRINO_PORT", "8080")))
    snap = backends.SnapshotBackend(backends.SNAPSHOT_DIR)
    log.info("live     %s", live.label)
    log.info("snapshot %s\n", snap.label)

    problems: list[str] = []
    for name, q in all_queries():
        try:
            found = compare(name, live.frame(q), snap.frame(q))
        except Exception as exc:  # noqa: BLE001
            found = [f"{name}: {type(exc).__name__}: {str(exc)[:200]}"]
        problems += found
        log.info("  [%s] %-22s", "FAIL" if found else "PASS", name)
        for p in found:
            log.info("         %s", p)

    if problems:
        log.info("\n  %d difference(s) — the hosted dashboard would not match the local one",
                 len(problems))
        return 1
    log.info("\n  IDENTICAL — %d queries, both engines, same rows in the same order",
             len(all_queries()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
