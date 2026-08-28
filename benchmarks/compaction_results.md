# Compaction benchmark

Generated 2026-08-28T04:28:11Z by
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
| before | 60 | 53.6 KB | 3.14 MB | **547.3 ms** |
| after  | 1 | 1727.1 KB | 1.69 MB | **132.5 ms** |

- **75.8%** lower median latency (4.13x)
- 60 files compacted to 1
  (60 rewritten, 1 added)
  in 1099 ms
- range before: 463.3–1036.1 ms · after: 123.3–150.7 ms
- rows unchanged: 20,730 -> 20,730

## Why this is the number that matters

The cost is per-file, not per-row: every data file means a footer read, a
row-group scan and a task to schedule. At 20,730 rows the
data itself is trivial; the 60 files are the entire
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
    "data_files": 60,
    "records": 20730,
    "total_mb": 3.14,
    "avg_file_kb": 53.6,
    "median_ms": 547.3,
    "min_ms": 463.3,
    "max_ms": 1036.1
  },
  "after": {
    "phase": "after compaction",
    "data_files": 1,
    "records": 20730,
    "total_mb": 1.69,
    "avg_file_kb": 1727.1,
    "median_ms": 132.5,
    "min_ms": 123.3,
    "max_ms": 150.7
  },
  "compaction": {
    "table": "lakehouse.ops.bench_vehicle_positions",
    "operation": "rewrite_data_files",
    "duration_ms": 1099,
    "rewritten_data_files": 60,
    "added_data_files": 1
  }
}
```
