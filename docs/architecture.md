# Architecture

<!-- Generated from site/architecture.svg by scripts/sync_diagram.py.
     Edit the SVG, then run `make diagram`. -->
![transit-lakehouse architecture](architecture.svg)

The SVG adapts to your GitHub theme; [`architecture.png`](architecture.png)
is the same drawing for anywhere SVG is not rendered.

The two arrows worth following are the dashed one running backwards from
the dimensions into `silver_dedup_join` — that is the as-of resolution,
and it is why an event joins the schedule that was in force on its own
service date — and the one from `bronze` into the quality gate, which
decides whether a batch is promoted or quarantined whole.

## Why each piece

| Choice | Reason |
|---|---|
| **Redpanda** over Kafka | Single binary, no ZooKeeper/KRaft ceremony. Same Kafka API, so nothing downstream knows the difference. |
| **Iceberg** over Delta/Hudi | Engine-neutral: Spark writes and Trino reads the same tables through one REST catalog. Hidden partitioning means `hours(ingest_ts)` without an `ingest_hour` column for every query to remember. See [the comparison](#iceberg-vs-delta-vs-hudi). |
| **Nessie** as catalog | Speaks the Iceberg REST protocol, so Spark and Trino share one catalog with no Hive Metastore. Git-style branches make write-audit-publish a natural next step. |
| **Spark** over Flink | More postings ask for it. Flink would genuinely be better here — true event-time streaming with real watermark semantics rather than micro-batches — and the watermark discussion below is partly a consequence of that choice. |
| **merge-on-read** for silver | Continuous upserts; copy-on-write would rewrite whole partitions per micro-batch. The cost is read amplification that grows until compaction, which is what the benchmark measures. |
| **Go** for the producer | A long-running network service is what Go is for, and it ships as a 13 MB static binary with no interpreter or C library. It did not make ingest faster — the Python version's hot path was already C — and the [README](../README.md#the-producer-rewritten-in-go) has the measurements. |
| **Trino** for serving | dbt and the dashboard hit the same tables Spark writes, with no copy step. |
| **DuckDB** as a second serving engine | Lets the dashboard run without the stack, and turns the portable-SQL claim into something `make verify-snapshot` can check. The browser build reuses it through Pyodide. See [serving.md](serving.md). |

The serving layer is documented separately in [serving.md](serving.md),
because "the same module over the same SQL, on three engines" is a design
claim that needs its own page rather than a row in a table.

## Data flow in one paragraph

The producer polls two protobuf feeds on independent cadences, decodes
them, and publishes one JSON envelope per entity keyed by vehicle so all
events for a vehicle stay ordered on one partition. Bronze appends them
verbatim with Kafka provenance stamped on every row. The quality gate
evaluates each bronze batch and either promotes it or quarantines it
whole. Silver deduplicates on `(vehicle_id, event_timestamp)`, classifies
late arrivals by arrival lag, flags GPS outliers without dropping them,
and joins to the route/stop/trip definitions that were in force on the
event's own service date. dbt builds the gold marts over Trino, and
Iceberg maintenance compacts the small files that a 30-second trigger
inevitably produces. The dashboard reads those gold marts back out
through Trino — or through DuckDB over a frozen export of them, which is
how the published copy runs with no stack at all.
