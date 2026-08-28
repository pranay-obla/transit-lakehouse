"""Proof for hard part #3: a past event joins to the past schedule.

The live RT feed only ever produces events for today, so today's events
alone cannot demonstrate that the as-of join actually reaches back. This
script probes the real dimension history directly: it finds routes that
genuinely changed across the loaded static releases and resolves each one
at a date inside every validity window, showing the attributes differ.

Nothing here is synthetic except the probe dates.
"""
from __future__ import annotations

import logging

from pyspark.sql import functions as F

from common.config import LAKE
from streaming.lib.session import build_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("prove_scd2")

FAR_FUTURE = "DATE '9999-12-31'"


def main() -> int:
    spark = build_spark("prove_scd2", openlineage=False)

    print("\n=== 1. invariants that must hold for any Type 2 dimension ===")
    for dim, key in ((LAKE.t_dim_routes, "route_id"),
                     (LAKE.t_dim_stops, "stop_id"),
                     (LAKE.t_dim_trips, "trip_id")):
        spark.sql(f"""
            SELECT '{dim.split('.')[-1]}' AS dimension,
              (SELECT count(*) FROM (
                   SELECT {key} FROM {dim} WHERE is_current
                   GROUP BY {key} HAVING count(*) > 1))          AS keys_with_two_current_rows,
              (SELECT count(*) FROM {dim} a JOIN {dim} b
                 ON a.{key} = b.{key} AND a.valid_from < b.valid_from
                AND coalesce(a.valid_to, {FAR_FUTURE}) >= b.valid_from)
                                                                  AS overlapping_windows,
              (SELECT count(*) FROM {dim}
                WHERE valid_to IS NOT NULL AND valid_to < valid_from)
                                                                  AS inverted_windows
        """).show(truncate=False)

    print("\n=== 2. routes that actually changed across the loaded releases ===")
    changed = spark.sql(f"""
        SELECT route_id, count(*) AS versions
        FROM {LAKE.t_dim_routes}
        GROUP BY route_id HAVING count(*) > 1
        ORDER BY versions DESC, route_id
        LIMIT 3
    """).collect()
    if not changed:
        log.warning("no versioned routes found — run `make seed VERSIONS=3` first")
        return 1

    for row in changed:
        rid = row["route_id"]
        print(f"\n  route {rid} — {row['versions']} versions in the dimension:")
        spark.sql(f"""
            SELECT valid_from, valid_to, is_current,
                   route_short_name, route_sort_order, route_color,
                   substr(row_hash, 1, 12) AS row_hash
            FROM {LAKE.t_dim_routes}
            WHERE route_id = '{rid}' ORDER BY valid_from
        """).show(truncate=False)

        # Probe the as-of join at a date inside each window. This is the
        # actual claim: the same route_id resolves to different attributes
        # depending only on the date you ask about.
        print(f"  as-of resolution for {rid}:")
        spark.sql(f"""
            WITH windows AS (
                SELECT valid_from AS probe_date FROM {LAKE.t_dim_routes} WHERE route_id = '{rid}'
            )
            SELECT w.probe_date,
                   r.route_sort_order,
                   r.valid_from, r.valid_to,
                   substr(r.row_hash, 1, 12) AS resolved_hash
            FROM windows w
            LEFT JOIN {LAKE.t_dim_routes} r
                   ON r.route_id = '{rid}'
                  AND w.probe_date >= r.valid_from
                  AND w.probe_date <= coalesce(r.valid_to, {FAR_FUTURE})
            ORDER BY w.probe_date
        """).show(truncate=False)

    print("\n=== 3. every probe date resolves to exactly one version ===")
    spark.sql(f"""
        WITH probes AS (
            SELECT DISTINCT route_id, valid_from AS probe_date FROM {LAKE.t_dim_routes}
        )
        SELECT count(*) AS probe_dates,
               sum(CASE WHEN n = 1 THEN 1 ELSE 0 END) AS resolving_to_exactly_one,
               sum(CASE WHEN n <> 1 THEN 1 ELSE 0 END) AS ambiguous_or_unresolved
        FROM (
            SELECT p.route_id, p.probe_date, count(r.route_id) AS n
            FROM probes p
            LEFT JOIN {LAKE.t_dim_routes} r
                   ON r.route_id = p.route_id
                  AND p.probe_date >= r.valid_from
                  AND p.probe_date <= coalesce(r.valid_to, {FAR_FUTURE})
            GROUP BY p.route_id, p.probe_date
        )
    """).show(truncate=False)

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
