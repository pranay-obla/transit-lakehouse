# Architecture

```mermaid
flowchart LR
    subgraph src["MBTA (live)"]
        VP["VehiclePositions.pb<br/>~790 vehicles / poll"]
        TU["TripUpdates.pb<br/>~2.1k trips, ~36k STUs"]
        ST["static GTFS zip<br/>1003 dated releases"]
    end

    subgraph ing["ingest"]
        P["producer.py<br/>protobuf → JSON envelope<br/>+ raw bytes retained"]
        L["static_gtfs_loader.py<br/>SCD2 upsert"]
    end

    RP[("Redpanda<br/>6 partitions, keyed by vehicle")]

    subgraph proc["Spark Structured Streaming"]
        B["bronze_ingest<br/>append only"]
        G{{"quality gate<br/>pass → promote<br/>fail → quarantine"}}
        S["silver_dedup_join<br/>dedup · watermark · GPS flags<br/>as-of SCD2 join"]
        TUS["silver_trip_updates<br/>explode + collapse"]
    end

    subgraph lake["Iceberg on MinIO (Nessie REST catalog)"]
        BR[("bronze<br/>hours(ingest_ts)")]
        SI[("silver<br/>days(event_timestamp)")]
        DIM[("dim_routes / stops / trips<br/>valid_from · valid_to")]
        QU[("quarantine")]
        LE[("late_events")]
        GO[("gold")]
    end

    DBT["dbt over Trino<br/>OTP · headway · dwell · bunching"]
    DASH["Streamlit"]
    MQ["Marquez<br/>OpenLineage"]

    VP --> P
    TU --> P
    ST --> L
    P --> RP --> B --> BR
    BR --> G
    G -- pass --> S
    G -- pass --> TUS
    G -- fail --> QU
    L --> DIM
    DIM -.->|as of service_date| S
    S --> SI
    S --> LE
    TUS --> SI
    SI --> DBT --> GO --> DASH
    B -.-> MQ
    S -.-> MQ

    classDef store fill:#1f2937,stroke:#4b5563,color:#e5e7eb
    classDef gate fill:#7c2d12,stroke:#ea580c,color:#fed7aa
    class BR,SI,DIM,QU,LE,GO,RP store
    class G gate
```

## Why each piece

| Choice | Reason |
|---|---|
| **Redpanda** over Kafka | Single binary, no ZooKeeper/KRaft ceremony. Same Kafka API, so nothing downstream knows the difference. |
| **Iceberg** over Delta/Hudi | Engine-neutral: Spark writes and Trino reads the same tables through one REST catalog. Hidden partitioning means `hours(ingest_ts)` without an `ingest_hour` column for every query to remember. See [the comparison](#iceberg-vs-delta-vs-hudi). |
| **Nessie** as catalog | Speaks the Iceberg REST protocol, so Spark and Trino share one catalog with no Hive Metastore. Git-style branches make write-audit-publish a natural next step. |
| **Spark** over Flink | More postings ask for it. Flink would genuinely be better here — true event-time streaming with real watermark semantics rather than micro-batches — and the watermark discussion below is partly a consequence of that choice. |
| **merge-on-read** for silver | Continuous upserts; copy-on-write would rewrite whole partitions per micro-batch. The cost is read amplification that grows until compaction, which is what the benchmark measures. |
| **Trino** for serving | dbt and the dashboard hit the same tables Spark writes, with no copy step. |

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
inevitably produces.
