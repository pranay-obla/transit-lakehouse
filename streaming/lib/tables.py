"""Shared helpers for writing to Iceberg tables."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


def align_to_table(spark: SparkSession, df: DataFrame, table: str) -> DataFrame:
    """Project `df` into the target table's declared column order.

    `INSERT INTO ... SELECT *` and `MERGE ... UPDATE SET *` match by
    position, not by name. A staged frame that builds its columns in a
    different order than the DDL declares them will happily write
    row_hash into feed_version. Select by name instead, and fail loudly
    if a column is missing rather than silently writing nulls.
    """
    cols = [f.name for f in spark.table(table).schema.fields]
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"{table}: staged frame is missing {missing}")
    return df.select(*cols)


def sql_str(value: str) -> str:
    """Single-quoted SQL literal with embedded quotes escaped."""
    return "'" + value.replace("'", "''") + "'"
