# Compaction benchmark

Generated 2026-11-26T03:56:29Z by
`make benchmark` (`benchmarks/compaction_benchmark.py`).

## What is being measured

`ops.bench_vehicle_positions` is loaded with the real
`silver.vehicle_positions` rows written as **60 separate Iceberg
commits**, reproducing the file layout a 30-second streaming trigger
produces over 60 intervals. The benchmark query is a
gold-shaped aggregation (filter, group by route/hour, count-distinct,
approximate percentile) that has to touch every data file.

Each phase is timed 7 times with the Spark cache cleared between
runs; the median is reported because the first run of any phase is
dominated by planning and page-cache misses.

## Result

| | data files | avg file size | total size | median query |
|---|---:|---:|---:|---:|
| before | 120 | 68.4 KB | 8.01 MB | **937.4 ms** |
| after  | 2 | 2396.6 KB | 4.68 MB | **208.7 ms** |

- **77.7%** lower median latency (4.49x)
- 120 files compacted to 2
  (120 rewritten, 2 added)
  in 1131 ms
- range before: 881.7–1876.2 ms · after: 199.6–236.0 ms
- rows unchanged: 58,863 -> 58,863

## Why this is the number that matters

The cost is per-file, not per-row: every data file means a footer read, a
row-group scan and a task to schedule. At 58,863 rows the
data itself is trivial; the 120 files are the entire
cost. This is why a lakehouse that works fine in week one is slow in
month three, and why `rewrite_data_files` belongs on a schedule rather
than in an incident postmortem.

Note that compaction alone does not reclaim space -- the pre-compaction
files stay referenced until `expire_snapshots` runs, which is why
`make compact` runs both, in that order.

## Raw

```json
{
  "before": {
    "phase": "before compaction",
    "data_files": 120,
    "records": 58863,
    "total_mb": 8.01,
    "avg_file_kb": 68.4,
    "median_ms": 937.4,
    "min_ms": 881.7,
    "max_ms": 1876.2
  },
  "after": {
    "phase": "after compaction",
    "data_files": 2,
    "records": 58863,
    "total_mb": 4.68,
    "avg_file_kb": 2396.6,
    "median_ms": 208.7,
    "min_ms": 199.6,
    "max_ms": 236.0
  },
  "compaction": {
    "table": "lakehouse.ops.bench_vehicle_positions",
    "operation": "rewrite_data_files",
    "duration_ms": 1131,
    "rewritten_data_files": 120,
    "added_data_files": 2
  }
}
```
