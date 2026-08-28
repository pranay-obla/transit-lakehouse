"""Measure what small files actually cost, then what compaction buys back.

Honest framing of what this does:

A table that has only been written a few times has nothing to compact, so
the benchmark first *reproduces* the file layout that a 30-second
streaming trigger produces over a few hours. It does that by writing real
silver rows through the ordinary Iceberg writer in N sequential
micro-batches -- the same code path, the same commit-per-batch behaviour,
just compressed in wall-clock time. No synthetic rows are invented; the
data is the real vehicle positions, sliced by minute.

It then runs a representative gold-style aggregation, compacts, and runs
it again. Both timings are medians over several runs with the query
re-planned each time, because a single cold-vs-warm pair mostly measures
the page cache.

Writes to ops.bench_vehicle_positions -- never to bronze or silver.
"""
from __future__ import annotations

import argparse
import json
import logging
import statistics
import time
from datetime import datetime
from typing import Dict, List

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.config import LAKE
from streaming.lib.session import build_spark
from streaming.maintenance import compact, file_stats

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("bench")

BENCH_TABLE = f"{LAKE.catalog}.ops.bench_vehicle_positions"

# A gold-shaped query: filter, group, aggregate, percentile. Touches every
# data file, which is exactly the cost small files impose.
BENCH_QUERY = f"""
SELECT route_id,
       date_trunc('hour', event_timestamp)      AS event_hour,
       count(*)                                  AS pings,
       count(DISTINCT vehicle_id)                AS vehicles,
       avg(speed)                                AS avg_speed,
       percentile_approx(implied_speed_mps, 0.9) AS p90_implied_speed,
       sum(dist_from_prev_m)                     AS distance_m
FROM {BENCH_TABLE}
WHERE NOT is_gps_outlier
GROUP BY route_id, date_trunc('hour', event_timestamp)
ORDER BY pings DESC
"""


def fragment(spark: SparkSession, batches: int) -> None:
    """Rewrite silver into the benchmark table as N separate commits."""
    spark.sql(f"DROP TABLE IF EXISTS {BENCH_TABLE}")
    source = spark.table(LAKE.t_silver_vp)

    # Slice by a stable hash so every batch is a similar size, mimicking
    # a steady arrival rate rather than a bursty one.
    sliced = source.withColumn("_slice", F.abs(F.hash("vehicle_id", "event_timestamp")) % batches)

    log.info("fragmenting %s rows into %d commits", source.count(), batches)
    for i in range(batches):
        part = sliced.filter(F.col("_slice") == i).drop("_slice")
        writer = part.writeTo(BENCH_TABLE).using("iceberg").partitionedBy(
            F.days("event_timestamp")
        ).tableProperty("format-version", "2").tableProperty(
            "write.parquet.compression-codec", "zstd")
        if i == 0:
            writer.create()
        else:
            part.writeTo(BENCH_TABLE).append()
        if (i + 1) % 10 == 0:
            log.info("  %d/%d commits", i + 1, batches)


def time_query(spark: SparkSession, runs: int) -> List[float]:
    timings = []
    for _ in range(runs):
        # Clear cached plans/state so each run re-plans against the
        # current snapshot instead of reusing the previous result.
        spark.catalog.clearCache()
        started = time.perf_counter()
        spark.sql(BENCH_QUERY).collect()
        timings.append((time.perf_counter() - started) * 1000)
    return timings


def summarise(name: str, stats: Dict, timings: List[float]) -> Dict:
    return {
        "phase": name,
        "data_files": int(stats["files"]),
        "records": int(stats["records"]),
        "total_mb": round(stats["bytes"] / 1024 / 1024, 2),
        "avg_file_kb": round(stats["avg_bytes"] / 1024, 1),
        "median_ms": round(statistics.median(timings), 1),
        "min_ms": round(min(timings), 1),
        "max_ms": round(max(timings), 1),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batches", type=int, default=60,
                    help="number of separate commits to fragment into")
    ap.add_argument("--runs", type=int, default=7, help="timed runs per phase")
    ap.add_argument("--target-mb", type=int, default=128)
    ap.add_argument("--out", default="/opt/app/benchmarks/compaction_results.md")
    args = ap.parse_args()

    spark = build_spark("compaction_benchmark", openlineage=False)

    fragment(spark, args.batches)

    before_stats = file_stats(spark, BENCH_TABLE)
    before_timings = time_query(spark, args.runs)
    before = summarise("before compaction", before_stats, before_timings)
    log.info("before: %s", before)

    entry = compact(spark, BENCH_TABLE, args.target_mb)

    after_stats = file_stats(spark, BENCH_TABLE)
    after_timings = time_query(spark, args.runs)
    after = summarise("after compaction", after_stats, after_timings)
    log.info("after: %s", after)

    speedup = before["median_ms"] / after["median_ms"] if after["median_ms"] else 0
    delta_pct = 100 * (before["median_ms"] - after["median_ms"]) / before["median_ms"] \
        if before["median_ms"] else 0

    report = f"""# Compaction benchmark

Generated {datetime.utcnow().isoformat(timespec='seconds')}Z by
`make benchmark` (`benchmarks/compaction_benchmark.py`).

## What is being measured

`ops.bench_vehicle_positions` is loaded with the real
`silver.vehicle_positions` rows written as **{args.batches} separate Iceberg
commits**, reproducing the file layout a 30-second streaming trigger
produces over {args.batches} intervals. The benchmark query is a
gold-shaped aggregation (filter, group by route/hour, count-distinct,
approximate percentile) that has to touch every data file.

Each phase is timed {args.runs} times with the Spark cache cleared between
runs; the median is reported because the first run of any phase is
dominated by planning and page-cache misses.

## Result

| | data files | avg file size | total size | median query |
|---|---:|---:|---:|---:|
| before | {before['data_files']} | {before['avg_file_kb']} KB | {before['total_mb']} MB | **{before['median_ms']} ms** |
| after  | {after['data_files']} | {after['avg_file_kb']} KB | {after['total_mb']} MB | **{after['median_ms']} ms** |

- **{delta_pct:.1f}%** lower median latency ({speedup:.2f}x)
- {before['data_files']} files compacted to {after['data_files']}
  ({entry['rewritten_data_files']} rewritten, {entry['added_data_files']} added)
  in {entry['duration_ms']} ms
- range before: {before['min_ms']}–{before['max_ms']} ms · after: {after['min_ms']}–{after['max_ms']} ms
- rows unchanged: {before['records']:,} -> {after['records']:,}

## Why this is the number that matters

The cost is per-file, not per-row: every data file means a footer read, a
row-group scan and a task to schedule. At {before['records']:,} rows the
data itself is trivial; the {before['data_files']} files are the entire
cost. This is why a lakehouse that works fine in week one is slow in
month three, and why `rewrite_data_files` belongs on a schedule rather
than in an incident postmortem.

Note that compaction alone does not reclaim space -- the pre-compaction
files stay referenced until `expire_snapshots` runs, which is why
`make compact` runs both, in that order.

## Raw

```json
{json.dumps({"before": before, "after": after, "compaction": {k: v for k, v in entry.items() if k not in ("before", "after")}}, indent=2)}
```
"""
    with open(args.out, "w") as fh:
        fh.write(report)
    print(report)

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
