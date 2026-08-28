"""Create every namespace and Iceberg table. Idempotent.

Schema decisions worth knowing about:

* Bronze keeps `raw_pb_b64` alongside the decoded columns. The RT feed is
  a live window, not an archive — a byte dropped at ingest is gone. With
  the original entity bytes retained, a decoder bug is a reprocessing
  job, not a data loss incident.

* Bronze partitions on hours(ingest_ts) per the medallion spec. On this
  volume that deliberately produces many small files, which is what the
  compaction benchmark measures.

* Silver uses merge-on-read. Upserts arrive continuously, and
  copy-on-write would rewrite whole partitions per micro-batch. The cost
  is read amplification that grows until compaction runs — which is the
  honest version of this trade-off, and the thing `make compact` fixes.
"""
from __future__ import annotations

import logging

from common.config import LAKE
from streaming.lib.session import build_spark, ensure_namespaces

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("create_tables")

# Common Iceberg properties. format-version 2 is required for MERGE INTO
# and row-level deletes.
_V2 = """
  'format-version' = '2',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '20'
"""

_MOR = """
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode'  = 'merge-on-read'
"""

DDL: list[tuple[str, str]] = []


def ddl(name: str, sql: str) -> None:
    DDL.append((name, sql))


# ── bronze ──────────────────────────────────────────────────────────────
ddl("bronze.vehicle_positions_raw", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_bronze_vp} (
    -- ingest envelope
    ingest_ts               TIMESTAMP   COMMENT 'producer wall clock; the partition key',
    feed_timestamp          TIMESTAMP   COMMENT 'agency header timestamp for the snapshot',
    schema_version          INT         COMMENT 'envelope version emitted by the producer',
    agency                  STRING,

    -- kafka provenance: how we prove where a row came from
    kafka_topic             STRING,
    kafka_partition         INT,
    kafka_offset            BIGINT,
    kafka_timestamp         TIMESTAMP,

    -- decoded vehicle position
    entity_id               STRING,
    is_deleted              BOOLEAN,
    vehicle_id              STRING,
    vehicle_label           STRING,
    event_timestamp         TIMESTAMP   COMMENT 'when the vehicle reported, not when we saw it',
    latitude                DOUBLE,
    longitude               DOUBLE,
    bearing                 FLOAT,
    speed                   FLOAT,
    odometer                DOUBLE,
    current_stop_sequence   INT,
    stop_id                 STRING,
    current_status          STRING,
    congestion_level        INT,
    occupancy_status        STRING,
    occupancy_percentage    INT,
    trip_id                 STRING,
    route_id                STRING,
    direction_id            INT,
    start_time              STRING,
    start_date              STRING,
    schedule_relationship   STRING,

    -- full-fidelity original bytes
    raw_pb_b64              STRING      COMMENT 'base64 FeedEntity; enables in-place re-decode'
)
USING iceberg
PARTITIONED BY (hours(ingest_ts))
TBLPROPERTIES ({_V2},
  'write.parquet.compression-codec' = 'zstd',
  'comment' = 'Append-only. Never mutated, never deduplicated.'
)
""")

ddl("bronze.trip_updates_raw", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_bronze_tu} (
    ingest_ts               TIMESTAMP,
    feed_timestamp          TIMESTAMP,
    schema_version          INT,
    agency                  STRING,

    kafka_topic             STRING,
    kafka_partition         INT,
    kafka_offset            BIGINT,
    kafka_timestamp         TIMESTAMP,

    entity_id               STRING,
    is_deleted              BOOLEAN,
    event_timestamp         TIMESTAMP,
    delay                   INT,
    vehicle_id              STRING,
    vehicle_label           STRING,
    trip_id                 STRING,
    route_id                STRING,
    direction_id            INT,
    start_time              STRING,
    start_date              STRING,
    schedule_relationship   STRING,

    -- nested, not exploded: ~36k stop_time_updates per poll, almost all
    -- identical to the previous poll. Silver explodes and keeps changes.
    stop_time_updates ARRAY<STRUCT<
        stop_sequence:          INT,
        stop_id:                STRING,
        arrival_time:           BIGINT,
        arrival_delay:          INT,
        arrival_uncertainty:    INT,
        departure_time:         BIGINT,
        departure_delay:        INT,
        departure_uncertainty:  INT,
        schedule_relationship:  STRING
    >>,

    raw_pb_b64              STRING
)
USING iceberg
PARTITIONED BY (hours(ingest_ts))
TBLPROPERTIES ({_V2},
  'write.parquet.compression-codec' = 'zstd'
)
""")

# ── silver ──────────────────────────────────────────────────────────────
ddl("silver.vehicle_positions", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_silver_vp} (
    -- natural key: MERGE target is (vehicle_id, event_timestamp)
    vehicle_id              STRING      NOT NULL,
    event_timestamp         TIMESTAMP   NOT NULL,

    vehicle_label           STRING,
    latitude                DOUBLE,
    longitude               DOUBLE,
    bearing                 FLOAT,
    speed                   FLOAT,
    current_stop_sequence   INT,
    stop_id                 STRING,
    current_status          STRING,
    occupancy_status        STRING,
    occupancy_percentage    INT,

    trip_id                 STRING,
    route_id                STRING,
    direction_id            INT,
    start_date              STRING,
    schedule_relationship   STRING,
    service_date            DATE        COMMENT 'GTFS service day, not calendar day',

    -- resolved against the schedule version in force on the event date
    route_short_name        STRING,
    route_long_name         STRING,
    route_type              INT,
    route_desc              STRING,
    stop_name               STRING,
    stop_lat                DOUBLE,
    stop_lon                DOUBLE,
    dim_feed_version        STRING      COMMENT 'static release that INTRODUCED the matched dimension version (not necessarily the one in force on the event date)',
    trip_in_schedule        BOOLEAN     COMMENT 'false for ADDED/shuttle trips absent from static GTFS',

    -- quality flags. Nothing here is dropped; it is labelled.
    is_gps_outlier          BOOLEAN,
    gps_outlier_reason      STRING,
    implied_speed_mps       DOUBLE,
    dist_from_prev_m        DOUBLE,
    secs_from_prev          BIGINT,
    is_outside_service_area BOOLEAN,
    is_stale                BOOLEAN,
    staleness_seconds       BIGINT      COMMENT 'feed_timestamp - event_timestamp',

    -- provenance
    ingest_ts               TIMESTAMP,
    kafka_partition         INT,
    kafka_offset            BIGINT,
    processed_at            TIMESTAMP,

    -- Hash of every meaningful column, excluding processed_at. The MERGE
    -- compares it and skips rows whose content is unchanged, so replaying
    -- a partition rewrites zero files instead of rewriting every file with
    -- identical content and a new processed_at. That is what makes the
    -- idempotency claim checkable at the storage layer, not just the
    -- row-count layer.
    content_hash            STRING
)
USING iceberg
PARTITIONED BY (days(event_timestamp))
TBLPROPERTIES ({_V2}, {_MOR},
  'write.parquet.compression-codec' = 'zstd'
)
""")

ddl("silver.late_events", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_late} (
    vehicle_id          STRING,
    event_timestamp     TIMESTAMP,
    trip_id             STRING,
    route_id            STRING,
    latitude            DOUBLE,
    longitude           DOUBLE,
    current_status      STRING,

    -- why it landed here
    lateness_seconds    BIGINT  COMMENT 'how far behind the watermark it arrived',
    watermark_at        TIMESTAMP,
    ingest_ts           TIMESTAMP,
    kafka_partition     INT,
    kafka_offset        BIGINT,
    captured_at         TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(event_timestamp))
TBLPROPERTIES ({_V2},
  'comment' = 'Side output. A watermark drops data; this is where it goes instead.'
)
""")

ddl("silver.trip_stop_predictions", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_silver_stu} (
    trip_id                 STRING NOT NULL,
    start_date              STRING,
    stop_sequence           INT    NOT NULL,
    stop_id                 STRING,

    arrival_time            TIMESTAMP,
    arrival_delay           INT,
    departure_time          TIMESTAMP,
    departure_delay         INT,
    schedule_relationship   STRING,

    route_id                STRING,
    direction_id            INT,
    vehicle_id              STRING,
    service_date            DATE,

    stop_name               STRING,
    dim_feed_version        STRING,

    -- prediction churn: how much this estimate moved before it settled
    prediction_revision     INT     COMMENT 'times this stop prediction changed',
    first_predicted_at      TIMESTAMP,
    event_timestamp         TIMESTAMP,
    ingest_ts               TIMESTAMP,
    processed_at            TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(event_timestamp))
TBLPROPERTIES ({_V2}, {_MOR},
  'write.parquet.compression-codec' = 'zstd'
)
""")

ddl("silver.quarantine", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_quarantine} (
    quarantine_id       STRING,
    quarantined_at      TIMESTAMP,
    source_table        STRING,
    batch_window_start  TIMESTAMP,
    batch_window_end    TIMESTAMP,

    failed_check        STRING  COMMENT 'which gate rejected the batch',
    observed_value      DOUBLE,
    threshold_value     DOUBLE,
    row_count           BIGINT,

    -- the batch itself, so a human can look at what actually failed
    sample_rows_json    STRING,
    released            BOOLEAN COMMENT 'set true once replayed after a fix',
    released_at         TIMESTAMP,
    notes               STRING
)
USING iceberg
PARTITIONED BY (days(quarantined_at))
TBLPROPERTIES ({_V2}, {_MOR})
""")

# ── SCD2 dimensions ─────────────────────────────────────────────────────
ddl("silver.gtfs_feed_versions", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_feed_versions} (
    feed_version        STRING NOT NULL,
    feed_start_date     DATE,
    feed_end_date       DATE,
    archive_url         STRING,
    -- From agency.txt. GTFS scheduled times are local clock times, so
    -- turning one into an instant is impossible without this.
    agency_timezone     STRING,
    loaded_at           TIMESTAMP,
    n_routes            BIGINT,
    n_stops             BIGINT,
    n_trips             BIGINT,
    source_sha256       STRING
)
USING iceberg
TBLPROPERTIES ({_V2}, {_MOR},
  'comment' = 'Registry of every static GTFS publication loaded.'
)
""")

ddl("silver.dim_routes", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_dim_routes} (
    route_id            STRING NOT NULL,
    agency_id           STRING,
    route_short_name    STRING,
    route_long_name     STRING,
    route_desc          STRING,
    route_type          INT,
    route_url           STRING,
    route_color         STRING,
    route_text_color    STRING,
    route_sort_order    INT,

    -- SCD2
    valid_from          DATE   NOT NULL COMMENT 'first service date this version applies to',
    valid_to            DATE            COMMENT 'NULL while current',
    is_current          BOOLEAN NOT NULL,
    feed_version        STRING          COMMENT 'static feed that introduced this version',
    row_hash            STRING          COMMENT 'hash of attributes; drives change detection',
    effective_at        TIMESTAMP
)
USING iceberg
PARTITIONED BY (is_current)
TBLPROPERTIES ({_V2}, {_MOR},
  'comment' = 'Type 2. A March trip joins Marchs route definition.'
)
""")

ddl("silver.dim_stops", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_dim_stops} (
    stop_id             STRING NOT NULL,
    stop_code           STRING,
    stop_name           STRING,
    stop_desc           STRING,
    stop_lat            DOUBLE,
    stop_lon            DOUBLE,
    zone_id             STRING,
    location_type       INT,
    parent_station      STRING,
    wheelchair_boarding INT,
    platform_code       STRING,

    valid_from          DATE   NOT NULL,
    valid_to            DATE,
    is_current          BOOLEAN NOT NULL,
    feed_version        STRING,
    row_hash            STRING,
    effective_at        TIMESTAMP
)
USING iceberg
PARTITIONED BY (is_current)
TBLPROPERTIES ({_V2}, {_MOR})
""")

ddl("silver.dim_trips", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_dim_trips} (
    trip_id                 STRING NOT NULL,
    route_id                STRING,
    service_id              STRING,
    trip_headsign           STRING,
    trip_short_name         STRING,
    direction_id            INT,
    block_id                STRING,
    shape_id                STRING,
    wheelchair_accessible   INT,
    bikes_allowed           INT,

    valid_from              DATE   NOT NULL,
    valid_to                DATE,
    is_current              BOOLEAN NOT NULL,
    feed_version            STRING,
    row_hash                STRING,
    effective_at            TIMESTAMP
)
USING iceberg
PARTITIONED BY (is_current)
TBLPROPERTIES ({_V2}, {_MOR})
""")

# ── ops ─────────────────────────────────────────────────────────────────
ddl("silver.schedule_stop_times", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_schedule_stop_times} (
    feed_version        STRING NOT NULL,
    valid_from          DATE   NOT NULL,
    valid_to            DATE,

    trip_id             STRING NOT NULL,
    stop_id             STRING,
    stop_sequence       INT,

    -- GTFS times legitimately exceed 24:00:00 for trips running past
    -- midnight ("25:30:00" is 1:30am on the *next* calendar day, still
    -- part of the previous service day). Storing seconds-since-service-
    -- day-start keeps that arithmetic correct; the raw string is kept
    -- so the transformation stays auditable.
    arrival_time_raw    STRING,
    departure_time_raw  STRING,
    arrival_seconds     INT,
    departure_seconds   INT,

    stop_headsign       STRING,
    pickup_type         INT,
    drop_off_type       INT,
    timepoint           INT,
    loaded_at           TIMESTAMP
)
USING iceberg
PARTITIONED BY (feed_version)
TBLPROPERTIES ({_V2},
  'write.parquet.compression-codec' = 'zstd',
  'comment' = 'Per-release snapshot of the scheduled timetable. Not row-versioned: 2M rows per release makes Type 2 disproportionate, and the release validity window already answers "which schedule was in force".'
)
""")

ddl("ops.quality_runs", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_quality_runs} (
    run_id              STRING,
    run_at              TIMESTAMP,
    gate                STRING  COMMENT 'e.g. bronze_to_silver',
    source_table        STRING,
    window_start        TIMESTAMP,
    window_end          TIMESTAMP,

    check_name          STRING,
    metric_value        DOUBLE,
    threshold           DOUBLE,
    comparator          STRING,
    passed              BOOLEAN,
    action              STRING  COMMENT 'promote | quarantine',
    row_count           BIGINT,
    details             STRING
)
USING iceberg
PARTITIONED BY (days(run_at))
TBLPROPERTIES ({_V2})
""")

ddl("ops.compaction_log", f"""
CREATE TABLE IF NOT EXISTS {LAKE.t_compaction_log} (
    run_id                  STRING,
    run_at                  TIMESTAMP,
    table_name              STRING,
    operation               STRING  COMMENT 'rewrite_data_files | expire_snapshots | rewrite_manifests',

    files_before            BIGINT,
    files_after             BIGINT,
    bytes_before            BIGINT,
    bytes_after             BIGINT,
    avg_file_bytes_before   DOUBLE,
    avg_file_bytes_after    DOUBLE,
    rewritten_data_files    BIGINT,
    added_data_files        BIGINT,
    duration_ms             BIGINT
)
USING iceberg
PARTITIONED BY (days(run_at))
TBLPROPERTIES ({_V2})
""")


def main() -> int:
    spark = build_spark("create_tables", openlineage=False)
    ensure_namespaces(spark, "bronze", "silver", "gold", "ops")

    for name, sql in DDL:
        spark.sql(sql)
        log.info("table ready: %s", name)

    log.info("--- catalog contents ---")
    for ns in ("bronze", "silver", "gold", "ops"):
        rows = spark.sql(f"SHOW TABLES IN {LAKE.catalog}.{ns}").collect()
        log.info("%-7s %s", ns, [r.tableName for r in rows] or "(empty)")

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
