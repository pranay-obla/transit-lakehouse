"""Where the dashboard's numbers come from.

Two backends answer the same queries:

``live``
    Trino over the Iceberg tables, through the same catalog Spark writes
    and dbt builds through. This is what runs under ``make up``.

``snapshot``
    DuckDB over ``serving/snapshot/``, a committed Parquet export of
    those same gold tables. This is what runs on Streamlit Community
    Cloud, where there is no Spark, no MinIO and no Trino — 7 GB of
    containers do not fit in a free hosting tier, and a portfolio link
    that only works on the author's laptop is not a portfolio link.

The snapshot is a frozen copy and the dashboard says so on every page
load, with the export timestamp. It is not a live feed pretending to be
one.

Selection is by ``DASHBOARD_BACKEND``: ``live``, ``snapshot``, or
``auto`` (the default) which probes Trino's port and falls back.
"""
from __future__ import annotations

import json
import os
import pathlib
import socket
from dataclasses import dataclass
from typing import Any

import pandas as pd

from serving.queries import Query

SNAPSHOT_DIR = pathlib.Path(
    os.getenv("DASHBOARD_SNAPSHOT_DIR") or pathlib.Path(__file__).parent / "snapshot"
)
MANIFEST = "manifest.json"


class Backend:
    kind = "unknown"
    label = "unknown"

    def frame(self, query: Query) -> pd.DataFrame:
        raise NotImplementedError

    @property
    def manifest(self) -> dict[str, Any]:
        return {}


# ── live: Trino ─────────────────────────────────────────────────────────

@dataclass
class TrinoBackend(Backend):
    host: str
    port: int
    kind = "live"

    def __post_init__(self) -> None:
        # Imported here, not at module scope, so the snapshot deployment
        # does not need the Trino driver installed at all.
        from trino.dbapi import connect

        self._conn = connect(host=self.host, port=self.port, user="dashboard", catalog="lakehouse")

    @property
    def label(self) -> str:  # type: ignore[override]
        return f"live · Trino at {self.host}:{self.port}"

    def frame(self, query: Query) -> pd.DataFrame:
        cur = self._conn.cursor()
        cur.execute(query.for_backend(self.kind))
        rows = cur.fetchall()
        cols = [d[0] for d in cur.description]
        return _numeric(pd.DataFrame(rows, columns=cols))


# ── snapshot: DuckDB over Parquet ───────────────────────────────────────

@dataclass
class SnapshotBackend(Backend):
    root: pathlib.Path
    kind = "snapshot"

    def __post_init__(self) -> None:
        import duckdb

        self._manifest = json.loads((self.root / MANIFEST).read_text())
        self._db = duckdb.connect(":memory:")
        for rel in sorted(self.root.rglob("*.parquet")):
            schema, table = rel.parent.name, rel.stem
            self._db.execute(f'create schema if not exists "{schema}"')
            # A view, not a table: DuckDB reads the Parquet lazily and
            # projection/predicate pushdown still applies, so the whole
            # snapshot never has to be resident.
            self._db.execute(
                f'create or replace view "{schema}"."{table}" as '
                f"select * from read_parquet('{rel.as_posix()}')"
            )

    @property
    def label(self) -> str:  # type: ignore[override]
        return f"snapshot · DuckDB over {self._manifest.get('exported_at', 'unknown date')}"

    @property
    def manifest(self) -> dict[str, Any]:  # type: ignore[override]
        return self._manifest

    def frame(self, query: Query) -> pd.DataFrame:
        return _numeric(self._db.execute(query.for_backend(self.kind)).df())


# ── selection ───────────────────────────────────────────────────────────

def _port_open(host: str, port: int, timeout: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def resolve() -> Backend:
    """Pick a backend from the environment.

    Raises RuntimeError with something actionable rather than returning a
    half-working object, because a dashboard that renders empty panels
    without saying why wastes more time than one that refuses to start.
    """
    want = (os.getenv("DASHBOARD_BACKEND") or "auto").lower()
    host = os.getenv("TRINO_HOST", "localhost")
    port = int(os.getenv("TRINO_PORT", "8080"))
    have_snapshot = (SNAPSHOT_DIR / MANIFEST).exists()

    if want == "live":
        return TrinoBackend(host, port)
    if want == "snapshot":
        if not have_snapshot:
            raise RuntimeError(
                f"DASHBOARD_BACKEND=snapshot but no {MANIFEST} in {SNAPSHOT_DIR}. "
                "Run `make export-snapshot` with the stack up."
            )
        return SnapshotBackend(SNAPSHOT_DIR)
    if want != "auto":
        raise RuntimeError(f"DASHBOARD_BACKEND must be live, snapshot or auto — got {want!r}")

    if _port_open(host, port):
        return TrinoBackend(host, port)
    if have_snapshot:
        return SnapshotBackend(SNAPSHOT_DIR)
    raise RuntimeError(
        f"no Trino at {host}:{port} and no snapshot in {SNAPSHOT_DIR}. "
        "Either `make up` or `make export-snapshot`."
    )


def _numeric(df: pd.DataFrame) -> pd.DataFrame:
    """Turn Decimal columns into floats.

    The gold tables carry ``decimal(38,16)`` percentages. Trino's driver
    hands those back as ``decimal.Decimal`` in an object column, which
    plots fine but formats as ``40.1908000000000000``; DuckDB hands back
    a float. Normalising here keeps the two backends rendering
    identically instead of differing by a dozen trailing zeros.
    """
    import decimal

    for col in df.columns:
        if df[col].dtype == object and df[col].map(lambda v: isinstance(v, decimal.Decimal)).any():
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df
