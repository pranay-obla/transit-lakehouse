"""Run ad-hoc SQL against the lakehouse catalog from Spark.

    docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[*]' \
        /opt/app/scripts/spark_sql.py "SELECT count(*) FROM lakehouse.bronze.vehicle_positions_raw"

Useful for the Iceberg metadata tables (`.files`, `.snapshots`, `.history`)
that Trino exposes differently and that the benchmarks depend on.
"""
from __future__ import annotations

import argparse
import sys

from streaming.lib.session import build_spark


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("sql", nargs="*", help="one or more SQL statements")
    ap.add_argument("-n", "--rows", type=int, default=50)
    ap.add_argument("--truncate", action="store_true", help="truncate wide columns")
    args = ap.parse_args()

    statements = args.sql or [sys.stdin.read()]
    spark = build_spark("spark_sql", openlineage=False)

    for stmt in statements:
        for part in (s.strip() for s in stmt.split(";")):
            if not part:
                continue
            print(f"\n\033[1m{part}\033[0m")
            spark.sql(part).show(args.rows, truncate=args.truncate)

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
