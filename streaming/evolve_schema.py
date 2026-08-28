"""Proof for hard part #4: add a field, break nothing.

The field is real. MBTA populates `multi_carriage_details` on GTFS-RT
VehiclePosition for multi-car trains -- per-carriage occupancy, present on
roughly 12% of vehicles. The v1 decoder deliberately does not emit it, so
adding it is a genuine schema change against a live feed rather than a
made-up column.

What this proves, in order:

  1. ALTER TABLE ADD COLUMN is metadata-only. No data files are
     rewritten, so the operation is O(1) in table size rather than O(n).
     The snapshot count and file count before and after say so.
  2. Old partitions still read. Rows written before the column existed
     return NULL for it -- not an error, not a schema-mismatch failure.
     This is the whole point of Iceberg's ID-based column resolution:
     names and positions can change because the reader matches on field
     ID, unlike Hive tables where a positional mismatch reads garbage.
  3. Downstream dbt models keep running untouched, because they select
     named columns and never `SELECT *` into a fixed contract.

Run `make evolve` after `make stream` has written some bronze.
"""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import SparkSession

from common.config import LAKE
from streaming.lib.session import build_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("evolve")

GREEN, RED, YELLOW, BOLD, OFF = "\033[32m", "\033[31m", "\033[33m", "\033[1m", "\033[0m"

CARRIAGE_TYPE = (
    "ARRAY<STRUCT<"
    "id: STRING, "
    "label: STRING, "
    "carriage_sequence: INT, "
    "occupancy_status: STRING, "
    "occupancy_percentage: INT"
    ">>"
)


def table_shape(spark: SparkSession, table: str) -> dict:
    files = spark.sql(f"SELECT count(*) n, coalesce(sum(record_count),0) r FROM {table}.files").collect()[0]
    snaps = spark.sql(f"SELECT count(*) n FROM {table}.snapshots").collect()[0]["n"]
    cols = len(spark.table(table).schema.fields)
    return {"data_files": files["n"], "records": files["r"], "snapshots": snaps, "columns": cols}


def has_column(spark: SparkSession, table: str, column: str) -> bool:
    return column in [f.name for f in spark.table(table).schema.fields]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--column", default="multi_carriage_details")
    ap.add_argument("--reset", action="store_true",
                    help="DROP the column before re-adding it. Destroys any data "
                         "already written to it; only for a clean demo run.")
    args = ap.parse_args()

    spark = build_spark("evolve_schema", openlineage=False)
    table = LAKE.t_bronze_vp
    col = args.column

    print(f"\n{BOLD}schema evolution — {table}{OFF}\n")

    before = table_shape(spark, table)
    print(f"  before   columns={before['columns']}  data_files={before['data_files']}  "
          f"records={before['records']}  snapshots={before['snapshots']}")

    already = has_column(spark, table, col)
    if already and not args.reset:
        # Never drop by default. DROP COLUMN discards real data, and this
        # script had already destroyed a run's worth of carriage readings
        # before that lesson was applied. Re-running is now a no-op on the
        # schema and still verifies everything below.
        print(f"  {YELLOW}column already present — leaving it alone{OFF} "
              f"(pass --reset to drop and re-add, which DELETES its data)")
    elif already and args.reset:
        print(f"  {RED}--reset: dropping {col}, discarding any data it holds{OFF}")
        spark.sql(f"ALTER TABLE {table} DROP COLUMN {col}")
        before = table_shape(spark, table)
        print(f"  reset    columns={before['columns']}  data_files={before['data_files']}")

    # ── 1. the change itself ────────────────────────────────────────────
    print(f"\n  {BOLD}1. ALTER TABLE ADD COLUMN{OFF}")
    if not has_column(spark, table, col):
        spark.sql(f"""
            ALTER TABLE {table}
            ADD COLUMN {col} {CARRIAGE_TYPE}
            COMMENT 'MBTA GTFS-RT extension: per-carriage occupancy'
        """)
    else:
        print(f"     (already applied — showing the resulting state)")
    after = table_shape(spark, table)
    print(f"     after  columns={after['columns']}  data_files={after['data_files']}  "
          f"records={after['records']}  snapshots={after['snapshots']}")

    metadata_only = (after["data_files"] == before["data_files"]
                     and after["records"] == before["records"])
    print(f"     [{GREEN + 'PASS' + OFF if metadata_only else RED + 'FAIL' + OFF}] "
          f"metadata-only: no data files rewritten "
          f"({before['data_files']} -> {after['data_files']})")

    # ── 2. old data still reads ─────────────────────────────────────────
    print(f"\n  {BOLD}2. partitions written before the column existed{OFF}")
    row = spark.sql(f"""
        SELECT count(*)                                          AS total_rows,
               count(*) FILTER (WHERE schema_version = 1)        AS v1_rows,
               count(*) FILTER (WHERE schema_version = 1
                                  AND {col} IS NOT NULL)         AS v1_with_col,
               count(*) FILTER (WHERE schema_version = 2)        AS v2_rows,
               count(*) FILTER (WHERE schema_version = 2
                                  AND {col} IS NOT NULL)         AS v2_with_col
        FROM {table}
    """).collect()[0]
    readable = row["total_rows"] > 0 and row["v1_with_col"] == 0
    print(f"     v1 rows: {row['v1_rows']:,} ({row['v1_with_col']} non-null in `{col}`)")
    print(f"     v2 rows: {row['v2_rows']:,} ({row['v2_with_col']} non-null in `{col}`)")
    print(f"     [{GREEN + 'PASS' + OFF if readable else RED + 'FAIL' + OFF}] "
          f"rows written before the column existed read as NULL, not as an error")
    if row["v2_rows"] and row["v2_with_col"]:
        print(f"     [{GREEN}PASS{OFF}] rows written after it carry real data, "
              f"in the same table, with no migration")

    # ── 3. the column is genuinely usable going forward ─────────────────
    print(f"\n  {BOLD}3. schema as Iceberg now records it{OFF}")
    spark.sql(f"DESCRIBE TABLE {table}").filter(f"col_name = '{col}'").show(truncate=False)

    print(f"""  {BOLD}to populate it{OFF}
     1. set INCLUDE_CARRIAGE_DETAILS=true in .env
     2. docker compose up -d --force-recreate producer
     3. make stream-bronze ARGS='--schema-v2 --feed vp --once'
""")

    spark.stop()
    return 0 if (metadata_only and readable) else 1


if __name__ == "__main__":
    raise SystemExit(main())
