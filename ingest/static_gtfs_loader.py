"""Static GTFS -> SCD Type 2 dimensions.

The agency republishes the whole schedule every couple of weeks. Routes
get renamed, stops move, trips appear and vanish. If you join realtime
events to *today's* schedule, a trip from three weeks ago silently gets
today's route definition and every historical metric quietly rots.

So the dimensions are Type 2: each version of a route/stop/trip carries
`valid_from` / `valid_to`, and silver joins on the schedule that was in
force on the event's own service date.

MBTA publishes 1000+ dated archives with `feed_start_date` /
`feed_end_date` already attached, which means the history is real. Load
three versions and you have genuine schedule drift to join against
instead of a synthetic one invented for the demo.

The SCD2 write is the standard two-step, because a single MERGE cannot
both close a row and insert its successor:

  1. MERGE ... WHEN MATCHED AND row_hash differs
       -> stamp valid_to on the outgoing row, clear is_current
  2. INSERT the new version for changed + brand-new entities

Both steps key off `row_hash`, so re-running the loader on a feed that is
already loaded changes nothing.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import logging
import os
import zipfile
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Dict, Iterable, List, Optional

import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from common.config import GTFS, LAKE
from streaming.lib.session import build_spark, ensure_namespaces
from streaming.lib.tables import align_to_table, sql_str

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("gtfs_static")


# ── which columns define a "version" of each entity ─────────────────────
@dataclass(frozen=True)
class DimSpec:
    name: str            # gtfs file, e.g. "routes"
    table: str           # target iceberg table
    key: str             # natural key column
    attrs: List[str]     # attributes that, when changed, create a new version
    int_cols: tuple = ()
    double_cols: tuple = ()


SPECS: Dict[str, DimSpec] = {
    "routes": DimSpec(
        name="routes", table=LAKE.t_dim_routes, key="route_id",
        attrs=["agency_id", "route_short_name", "route_long_name", "route_desc",
               "route_type", "route_url", "route_color", "route_text_color",
               "route_sort_order"],
        int_cols=("route_type", "route_sort_order"),
    ),
    "stops": DimSpec(
        name="stops", table=LAKE.t_dim_stops, key="stop_id",
        attrs=["stop_code", "stop_name", "stop_desc", "stop_lat", "stop_lon",
               "zone_id", "location_type", "parent_station",
               "wheelchair_boarding", "platform_code"],
        int_cols=("location_type", "wheelchair_boarding"),
        double_cols=("stop_lat", "stop_lon"),
    ),
    "trips": DimSpec(
        name="trips", table=LAKE.t_dim_trips, key="trip_id",
        attrs=["route_id", "service_id", "trip_headsign", "trip_short_name",
               "direction_id", "block_id", "shape_id",
               "wheelchair_accessible", "bikes_allowed"],
        int_cols=("direction_id", "wheelchair_accessible", "bikes_allowed"),
    ),
}


# ── feed discovery ──────────────────────────────────────────────────────
@dataclass(frozen=True)
class FeedRelease:
    feed_version: str
    start_date: date
    end_date: Optional[date]
    url: str


def _d(s: str) -> Optional[date]:
    s = (s or "").strip()
    return datetime.strptime(s, "%Y%m%d").date() if len(s) == 8 and s.isdigit() else None


def discover_releases(limit: int) -> List[FeedRelease]:
    """Most recent `limit` archived feed releases, oldest first.

    Loading oldest-first matters: SCD2 history only makes sense if
    versions are applied in the order they took effect.
    """
    log.info("fetching archive index %s", GTFS.archive_index)
    resp = requests.get(GTFS.archive_index, timeout=60)
    resp.raise_for_status()

    rows = list(csv.DictReader(io.StringIO(resp.text)))
    releases: List[FeedRelease] = []
    seen = set()
    for r in rows:  # the index is newest-first
        start = _d(r.get("feed_start_date", ""))
        url = (r.get("archive_url") or "").strip()
        if not start or not url:
            continue
        # One release per start date; the index sometimes lists several
        # revisions of the same service period.
        if start in seen:
            continue
        seen.add(start)
        releases.append(FeedRelease(
            feed_version=(r.get("feed_version") or start.isoformat()).strip(),
            start_date=start,
            end_date=_d(r.get("feed_end_date", "")),
            url=url,
        ))
        if len(releases) >= limit:
            break

    releases.sort(key=lambda x: x.start_date)
    for rel in releases:
        log.info("  release %s  valid %s -> %s", rel.start_date, rel.start_date,
                 rel.end_date or "current")
    return releases


def download(url: str, cache_dir: str) -> tuple[str, str]:
    """Download to cache (skipping if present) and return (path, sha256)."""
    os.makedirs(cache_dir, exist_ok=True)
    path = os.path.join(cache_dir, os.path.basename(url) or "gtfs.zip")
    if not os.path.exists(path):
        log.info("downloading %s", url)
        with requests.get(url, stream=True, timeout=300) as r:
            r.raise_for_status()
            with open(path, "wb") as fh:
                for chunk in r.iter_content(chunk_size=1 << 20):
                    fh.write(chunk)
    else:
        log.info("cached %s", path)

    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return path, h.hexdigest()


def read_gtfs_table(spark: SparkSession, zip_path: str, member: str) -> Optional[DataFrame]:
    """Read one .txt member out of the GTFS zip as a DataFrame of strings.

    Everything is read as a string and cast explicitly afterwards. GTFS
    files are full of empty fields, and letting Spark infer types means
    a column's type depends on which feed version you happened to load.
    """
    with zipfile.ZipFile(zip_path) as zf:
        names = {n.split("/")[-1]: n for n in zf.namelist()}
        target = names.get(f"{member}.txt")
        if target is None:
            log.warning("%s.txt absent from %s", member, os.path.basename(zip_path))
            return None
        raw = zf.read(target).decode("utf-8-sig")

    reader = csv.DictReader(io.StringIO(raw))
    fields = reader.fieldnames or []
    rows = [tuple((r.get(c) or None) for c in fields) for r in reader]
    if not rows:
        return None
    schema = StructType([StructField(c, StringType()) for c in fields])
    return spark.createDataFrame(rows, schema)


def stage(df: DataFrame, spec: DimSpec, rel: FeedRelease) -> DataFrame:
    """Cast, hash and stamp validity onto one release's worth of a dimension."""
    present = set(df.columns)
    for col in [spec.key] + spec.attrs:
        if col not in present:
            df = df.withColumn(col, F.lit(None).cast("string"))

    # row_hash drives change detection. Attributes are joined with ASCII
    # unit-separator (0x1f) and nulls replaced by 0x00 -- neither byte can
    # appear in a GTFS text field, so "a|b" + "c" cannot hash-collide with
    # "a" + "b|c", which a naive concat would allow.
    hash_input = F.concat_ws("\u001f", *[F.coalesce(F.col(c), F.lit("\u0000")) for c in spec.attrs])

    out = df.select(spec.key, *spec.attrs).withColumn("row_hash", F.sha2(hash_input, 256))
    for c in spec.int_cols:
        out = out.withColumn(c, F.col(c).cast("int"))
    for c in spec.double_cols:
        out = out.withColumn(c, F.col(c).cast("double"))

    return (
        out.dropDuplicates([spec.key])
        .withColumn("valid_from", F.to_date(F.lit(rel.start_date.isoformat())))
        .withColumn("valid_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
        .withColumn("feed_version", F.lit(rel.feed_version))
        .withColumn("effective_at", F.current_timestamp())
    )


def apply_scd2(spark: SparkSession, staged: DataFrame, spec: DimSpec, rel: FeedRelease) -> dict:
    """Two-step SCD2 upsert. Returns per-release change counts."""
    view = f"staged_{spec.name}"
    align_to_table(spark, staged, spec.table).createOrReplaceTempView(view)
    tbl = spec.table
    key = spec.key
    # A version ends the day before its successor takes effect, so
    # [valid_from, valid_to] windows are inclusive and never overlap.
    closed_on = rel.start_date - timedelta(days=1)

    existing = spark.table(tbl)
    if existing.isEmpty():
        spark.sql(f"INSERT INTO {tbl} SELECT * FROM {view}")
        n = staged.count()
        return {"inserted_new": n, "versioned": 0, "closed_deleted": 0, "unchanged": 0}

    # counts first — after the writes, "before" is unknowable
    stats = spark.sql(f"""
        SELECT
          count(*) FILTER (WHERE t.{key} IS NULL)                        AS inserted_new,
          count(*) FILTER (WHERE t.{key} IS NOT NULL
                             AND t.row_hash <> s.row_hash)               AS versioned,
          count(*) FILTER (WHERE t.{key} IS NOT NULL
                             AND t.row_hash  = s.row_hash)               AS unchanged
        FROM {view} s
        LEFT JOIN (SELECT * FROM {tbl} WHERE is_current) t USING ({key})
    """).collect()[0].asDict()

    # entities that disappeared from the feed entirely
    stats["closed_deleted"] = spark.sql(f"""
        SELECT count(*) AS n FROM {tbl} t
        WHERE t.is_current AND NOT EXISTS (SELECT 1 FROM {view} s WHERE s.{key} = t.{key})
    """).collect()[0]["n"]

    # ── step 1: close out rows whose attributes changed ─────────────────
    spark.sql(f"""
        MERGE INTO {tbl} t
        USING {view} s
          ON t.{key} = s.{key} AND t.is_current = true
        WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
            t.valid_to   = DATE '{closed_on}',
            t.is_current = false
    """)

    # ── step 1b: close out entities dropped from the schedule ───────────
    spark.sql(f"""
        UPDATE {tbl}
        SET valid_to = DATE '{closed_on}', is_current = false
        WHERE is_current
          AND {key} NOT IN (SELECT {key} FROM {view})
    """)

    # ── step 2: insert the new version for changed + new entities ───────
    # `NOT EXISTS ... is_current` is what makes this idempotent: after the
    # first run the successor row is itself current, so a replay inserts
    # nothing.
    spark.sql(f"""
        INSERT INTO {tbl}
        SELECT s.* FROM {view} s
        WHERE NOT EXISTS (
            SELECT 1 FROM {tbl} t
            WHERE t.{key} = s.{key} AND t.is_current = true AND t.row_hash = s.row_hash
        )
    """)
    return stats


def register_release(spark: SparkSession, rel: FeedRelease, sha: str, counts: Dict[str, int]) -> None:
    spark.sql(f"DELETE FROM {LAKE.t_feed_versions} "
              f"WHERE feed_version = {sql_str(rel.feed_version)}")
    row = spark.createDataFrame(
        [(rel.feed_version, rel.start_date, rel.end_date, rel.url, datetime.utcnow(),
          counts.get("routes", 0), counts.get("stops", 0), counts.get("trips", 0), sha)],
        "feed_version string, feed_start_date date, feed_end_date date, archive_url string, "
        "loaded_at timestamp, n_routes bigint, n_stops bigint, n_trips bigint, source_sha256 string",
    )
    row.writeTo(LAKE.t_feed_versions).append()


def already_loaded(spark: SparkSession, feed_version: str) -> bool:
    return spark.sql(
        f"SELECT 1 FROM {LAKE.t_feed_versions} WHERE feed_version = {sql_str(feed_version)} LIMIT 1"
    ).count() > 0


def load_release(spark: SparkSession, rel: FeedRelease, force: bool) -> None:
    if not force and already_loaded(spark, rel.feed_version):
        log.info("release %s already loaded — skipping", rel.start_date)
        return

    path, sha = download(rel.url, GTFS.cache_dir)
    counts: Dict[str, int] = {}

    log.info("── applying release %s (%s) ──", rel.start_date, rel.feed_version[:48])
    for spec in SPECS.values():
        df = read_gtfs_table(spark, path, spec.name)
        if df is None:
            continue
        staged = stage(df, spec, rel).cache()
        counts[spec.name] = staged.count()
        stats = apply_scd2(spark, staged, spec, rel)
        log.info(
            "  %-7s %6d rows | new %5d  new-version %5d  unchanged %5d  retired %4d",
            spec.name, counts[spec.name], stats["inserted_new"], stats["versioned"],
            stats["unchanged"], stats["closed_deleted"],
        )
        staged.unpersist()

    register_release(spark, rel, sha, counts)


def main() -> int:
    ap = argparse.ArgumentParser(description="Load static GTFS as SCD2 dimensions")
    ap.add_argument("--versions", type=int, default=3,
                    help="how many recent archived releases to load, oldest first")
    ap.add_argument("--force", action="store_true", help="reload even if already registered")
    args = ap.parse_args()

    spark = build_spark("static_gtfs_loader", shuffle_partitions=8)
    ensure_namespaces(spark, "silver")

    releases = discover_releases(args.versions)
    if not releases:
        log.error("no releases discovered from %s", GTFS.archive_index)
        return 1

    for rel in releases:
        load_release(spark, rel, args.force)

    log.info("── dimension summary ──")
    for spec in SPECS.values():
        spark.sql(f"""
            SELECT '{spec.name}' AS dim,
                   count(*) AS total_rows,
                   count(*) FILTER (WHERE is_current) AS current_rows,
                   count(*) FILTER (WHERE NOT is_current) AS historical_rows,
                   count(DISTINCT {spec.key}) AS entities
            FROM {spec.table}
        """).show(truncate=False)

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
