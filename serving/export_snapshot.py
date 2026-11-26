"""Freeze the gold layer into a committed Parquet snapshot.

Why this exists: the dashboard is the only part of this project a person
can be shown rather than told about, and it normally needs Trino, Nessie,
MinIO and Spark — roughly 7 GB of containers. Nothing free hosts that.
So the gold tables get exported to Parquet, committed, and served by
DuckDB in-process, which is small enough to run anywhere.

What this is **not**: a second pipeline. The export copies the tables dbt
built, through Trino, with no transformation beyond the two aggregates
the snapshot cannot recompute (bronze row counts and dimension version
counts, which would need the base tables it deliberately omits). Those
two are defined once in ``serving/queries.py`` and run here, so the
deployed dashboard and the local one cannot disagree.

The manifest records when, from where, and how many rows, and the
dashboard shows it. A frozen number presented as a live one is the exact
dishonesty the rest of this repo is built to avoid.

    make export-snapshot
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import pathlib
import shutil

import pandas as pd

from serving import queries
from serving.backends import MANIFEST, SNAPSHOT_DIR, TrinoBackend, _numeric
from serving.queries import Query

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("export-snapshot")

#: Columns dropped on the way out. ``sample_rows_json`` holds a blob of
#: raw protobuf-bearing bronze rows captured during the quarantine drill;
#: the dashboard never shows it, and a snapshot in git should not carry
#: base64 payloads it does not use.
DROP_COLUMNS = {"silver.quarantine": ["sample_rows_json"]}


def fetch(backend: TrinoBackend, sql: str) -> pd.DataFrame:
    cur = backend._conn.cursor()  # noqa: SLF001 — same module family
    cur.execute(sql)
    rows = cur.fetchall()
    return _numeric(pd.DataFrame(rows, columns=[d[0] for d in cur.description]))


def write(df: pd.DataFrame, root: pathlib.Path, qualified: str) -> dict:
    schema, table = qualified.split(".", 1)
    out = root / schema
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{table}.parquet"
    # zstd over snappy: the snapshot is committed to git and read once per
    # session, so size matters more than decompression speed.
    df.to_parquet(path, index=False, compression="zstd")
    kb = round(path.stat().st_size / 1024, 1)
    log.info("%-38s %7d rows  %8.1f KB", qualified, len(df), kb)
    return {"table": qualified, "rows": int(len(df)), "columns": list(df.columns), "kb": kb}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=pathlib.Path, default=SNAPSHOT_DIR)
    ap.add_argument("--host", default=None, help="Trino host (default: $TRINO_HOST)")
    args = ap.parse_args()

    import os

    backend = TrinoBackend(args.host or os.getenv("TRINO_HOST", "localhost"),
                           int(os.getenv("TRINO_PORT", "8080")))

    root: pathlib.Path = args.out
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)

    entries = []
    for qualified in queries.SNAPSHOT_TABLES:
        df = fetch(backend, f"select * from {qualified}")
        for col in DROP_COLUMNS.get(qualified, []):
            df = df.drop(columns=[col], errors="ignore")
        entries.append(write(df, root, qualified))

    for q in queries.SNAPSHOT_DERIVED:
        assert isinstance(q, Query) and q.materialize_as
        entries.append(write(fetch(backend, q.live), root, q.materialize_as))

    feeds = fetch(backend, queries.FEED_VERSIONS.live)
    span = fetch(backend, "select min(service_date) a, max(service_date) b from gold.gold_route_hourly")

    manifest = {
        "exported_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "lakehouse (Iceberg on MinIO, Nessie REST catalog) via Trino",
        "agency": "MBTA",
        "service_dates": [str(span.iloc[0]["a"]), str(span.iloc[0]["b"])],
        "schedule_releases": [str(d) for d in feeds["feed_start_date"]],
        "total_kb": round(sum(e["kb"] for e in entries), 1),
        "tables": entries,
        "note": (
            "Frozen export of the gold layer, served by DuckDB so the dashboard "
            "runs without the container stack. Produced by "
            "serving/export_snapshot.py; not a live feed."
        ),
    }
    (root / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n")
    log.info("wrote %s — %d tables, %.1f KB total", root / MANIFEST, len(entries), manifest["total_kb"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
