"""Iceberg table maintenance: compaction, snapshot expiry, orphan cleanup.

A streaming pipeline writing every 30 seconds produces one small file per
partition per micro-batch. Nothing is wrong with any individual write;
the table just accumulates thousands of 200 KB files, and every query
pays to open all of them. This is the single most common way a working
lakehouse becomes a slow one.

Three operations, in the order they must run:

  rewrite_data_files   merge small files into target-sized ones. On a
                       merge-on-read table this also materialises the
                       delete files, which is where most of the read
                       amplification actually lives.
  rewrite_manifests    the manifest list itself gets fragmented by
                       frequent commits; planning cost scales with it.
  expire_snapshots     until old snapshots expire, the rewritten small
                       files are still referenced and no space is
                       reclaimed. Compaction without expiry makes the
                       table *bigger*.

── what happens to a query running during compaction ──────────────────
Nothing. rewrite_data_files commits a new snapshot that points at the
new files; a query that started earlier keeps reading the snapshot it
resolved at start, from files that still exist because expire_snapshots
has not run yet. That is the whole argument for the ordering above and
for a retention window longer than the longest query.
"""
from __future__ import annotations

import argparse
import logging
import time
import uuid
from datetime import datetime
from typing import Dict, List, Optional

from pyspark.sql import SparkSession

from common.config import LAKE
from streaming.lib.session import build_spark
from streaming.lib.tables import align_to_table

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("maintenance")

MAINTAINED = [
    LAKE.t_bronze_vp,
    LAKE.t_bronze_tu,
    LAKE.t_silver_vp,
    LAKE.t_late,
]


def file_stats(spark: SparkSession, table: str) -> Dict[str, float]:
    row = spark.sql(f"""
        SELECT count(*)                       AS files,
               coalesce(sum(record_count), 0) AS records,
               coalesce(sum(file_size_in_bytes), 0) AS bytes,
               coalesce(avg(file_size_in_bytes), 0) AS avg_bytes
        FROM {table}.files
    """).collect()[0]
    return {"files": row["files"], "records": row["records"],
            "bytes": row["bytes"], "avg_bytes": float(row["avg_bytes"] or 0)}


def compact(spark: SparkSession, table: str, target_mb: int = 128,
            min_input_files: int = 2) -> Dict:
    before = file_stats(spark, table)
    started = time.time()

    # min-input-files=2 so the call is a no-op on an already-tidy table
    # rather than pointlessly rewriting a single file into itself.
    result = spark.sql(f"""
        CALL {LAKE.catalog}.system.rewrite_data_files(
            table => '{table.split('.', 1)[1]}',
            options => map(
                'target-file-size-bytes', '{target_mb * 1024 * 1024}',
                'min-input-files', '{min_input_files}'
            )
        )
    """).collect()[0]

    duration_ms = int((time.time() - started) * 1000)
    after = file_stats(spark, table)
    return {
        "table": table, "operation": "rewrite_data_files",
        "before": before, "after": after, "duration_ms": duration_ms,
        "rewritten_data_files": result["rewritten_data_files_count"],
        "added_data_files": result["added_data_files_count"],
    }


def rewrite_manifests(spark: SparkSession, table: str) -> Optional[Dict]:
    try:
        started = time.time()
        r = spark.sql(f"""
            CALL {LAKE.catalog}.system.rewrite_manifests(table => '{table.split('.', 1)[1]}')
        """).collect()[0]
        return {"table": table, "operation": "rewrite_manifests",
                "rewritten": r["rewritten_manifests_count"],
                "added": r["added_manifests_count"],
                "duration_ms": int((time.time() - started) * 1000)}
    except Exception as exc:
        log.warning("rewrite_manifests on %s: %s", table, exc)
        return None


def expire_snapshots(spark: SparkSession, table: str, retain_hours: int = 24,
                     retain_last: int = 5) -> Optional[Dict]:
    """Drop snapshots older than the retention window.

    retain_hours must exceed the longest query anyone runs against this
    table: expiring a snapshot deletes the files it uniquely references,
    and a long-running query still reading them will fail.
    """
    started = time.time()
    try:
        r = spark.sql(f"""
            CALL {LAKE.catalog}.system.expire_snapshots(
                table => '{table.split('.', 1)[1]}',
                older_than => TIMESTAMP '{datetime.utcnow().replace(microsecond=0)}' - INTERVAL {retain_hours} HOURS,
                retain_last => {retain_last}
            )
        """).collect()[0]
        return {"table": table, "operation": "expire_snapshots",
                "deleted_data_files": r["deleted_data_files_count"],
                "duration_ms": int((time.time() - started) * 1000)}
    except Exception as exc:
        log.warning("expire_snapshots on %s: %s", table, exc)
        return None


def log_run(spark: SparkSession, run_id: str, entry: Dict) -> None:
    b, a = entry["before"], entry["after"]
    df = spark.createDataFrame(
        [(run_id, datetime.utcnow(), entry["table"], entry["operation"],
          int(b["files"]), int(a["files"]), int(b["bytes"]), int(a["bytes"]),
          float(b["avg_bytes"]), float(a["avg_bytes"]),
          int(entry["rewritten_data_files"]), int(entry["added_data_files"]),
          int(entry["duration_ms"]))],
        "run_id string, run_at timestamp, table_name string, operation string, "
        "files_before bigint, files_after bigint, bytes_before bigint, bytes_after bigint, "
        "avg_file_bytes_before double, avg_file_bytes_after double, "
        "rewritten_data_files bigint, added_data_files bigint, duration_ms bigint",
    )
    align_to_table(spark, df, LAKE.t_compaction_log).writeTo(LAKE.t_compaction_log).append()


def main() -> int:
    ap = argparse.ArgumentParser(description="Iceberg maintenance")
    ap.add_argument("--all", action="store_true", help="every maintained table")
    ap.add_argument("--table", action="append", help="fully-qualified table name")
    ap.add_argument("--target-mb", type=int, default=128)
    ap.add_argument("--retain-hours", type=int, default=24)
    ap.add_argument("--skip-expire", action="store_true")
    args = ap.parse_args()

    tables: List[str] = MAINTAINED if args.all else (args.table or MAINTAINED)
    spark = build_spark("maintenance")
    run_id = str(uuid.uuid4())[:8]

    for table in tables:
        entry = compact(spark, table, args.target_mb)
        b, a = entry["before"], entry["after"]
        log.info(
            "%s: %d -> %d files (avg %.0f KB -> %.0f KB), %d rewritten in %dms",
            table, b["files"], a["files"],
            b["avg_bytes"] / 1024, a["avg_bytes"] / 1024,
            entry["rewritten_data_files"], entry["duration_ms"],
        )
        log_run(spark, run_id, entry)
        rewrite_manifests(spark, table)
        if not args.skip_expire:
            expire_snapshots(spark, table, args.retain_hours)

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
