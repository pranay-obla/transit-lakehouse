"""Replay a bronze partition through silver.

There is deliberately no separate backfill transform. Backfill calls the
same `process_batch` the streaming job calls, because the moment the two
paths diverge is the moment a reprocessed day stops matching a
streamed day — and that divergence is invisible until someone
reconciles a number months later.

The whole thing rests on the MERGE key `(vehicle_id, event_timestamp)`:
replaying a partition re-derives the same rows, hashes them to the same
content_hash, and the MERGE matches without updating. Running it twice
is the same as running it once.
"""
from __future__ import annotations

import argparse
import logging
import time
from typing import Optional

from pyspark.sql import functions as F

from common.config import LAKE
from streaming.lib.session import build_spark
from streaming.silver_dedup_join import run_batch

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("backfill")


def snapshot_state(spark, date_str: str) -> dict:
    """Everything needed to prove a replay changed nothing."""
    rows = spark.sql(f"""
        SELECT count(*)                          AS row_count,
               count(DISTINCT vehicle_id)        AS vehicles,
               sum(crc32(content_hash))          AS content_checksum
        FROM {LAKE.t_silver_vp}
        WHERE to_date(event_timestamp) = DATE '{date_str}'
    """).collect()[0].asDict()

    snap = spark.sql(f"""
        SELECT snapshot_id, summary
        FROM {LAKE.t_silver_vp}.snapshots ORDER BY committed_at DESC LIMIT 1
    """).collect()
    if snap:
        summary = snap[0]["summary"] or {}
        rows["snapshot_id"] = snap[0]["snapshot_id"]
        rows["added_records"] = int(summary.get("added-records", 0))
        rows["deleted_records"] = int(summary.get("deleted-records", 0))
        rows["added_files"] = int(summary.get("added-data-files", 0))
    return rows


def main() -> int:
    ap = argparse.ArgumentParser(description="replay a bronze partition through silver")
    ap.add_argument("--date", required=True, help="ingest date, YYYY-MM-DD")
    ap.add_argument("--hour", type=int, help="restrict to one ingest hour")
    args = ap.parse_args()

    spark = build_spark("backfill")
    started = time.time()
    stats = run_batch(spark, args.date, args.hour)
    log.info("backfill of %s finished in %.1fs: %s", args.date, time.time() - started, stats)

    state = snapshot_state(spark, args.date)
    log.info("silver state for %s: %s", args.date, state)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
