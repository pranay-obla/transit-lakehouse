"""Central configuration.

Every tunable lives in .env so that the same code runs in the producer
container, the Spark container and on a bare laptop without edits.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Tuple

from dotenv import load_dotenv

load_dotenv(override=False)


def _f(key: str, default: float) -> float:
    return float(os.getenv(key, default))


def _i(key: str, default: int) -> int:
    return int(os.getenv(key, default))


def _s(key: str, default: str = "") -> str:
    return os.getenv(key, default)


def _bbox(key: str, default: str) -> Tuple[float, float, float, float]:
    lat_min, lon_min, lat_max, lon_max = (float(x) for x in _s(key, default).split(","))
    return lat_min, lon_min, lat_max, lon_max


# ── kafka ───────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class KafkaConfig:
    bootstrap: str = field(default_factory=lambda: _s("KAFKA_BOOTSTRAP", "localhost:19092"))
    topic_vp: str = field(default_factory=lambda: _s("TOPIC_VEHICLE_POSITIONS", "gtfsrt.vehicle_positions"))
    topic_tu: str = field(default_factory=lambda: _s("TOPIC_TRIP_UPDATES", "gtfsrt.trip_updates"))


# ── gtfs source ─────────────────────────────────────────────────────────
@dataclass(frozen=True)
class GtfsConfig:
    agency: str = field(default_factory=lambda: _s("GTFS_AGENCY", "MBTA"))
    vp_url: str = field(default_factory=lambda: _s("GTFS_RT_VEHICLE_POSITIONS_URL"))
    tu_url: str = field(default_factory=lambda: _s("GTFS_RT_TRIP_UPDATES_URL"))
    static_url: str = field(default_factory=lambda: _s("GTFS_STATIC_URL"))
    archive_index: str = field(default_factory=lambda: _s("GTFS_STATIC_ARCHIVE_INDEX"))
    poll_vp: int = field(default_factory=lambda: _i("POLL_INTERVAL_VP", 20))
    poll_tu: int = field(default_factory=lambda: _i("POLL_INTERVAL_TU", 60))
    cache_dir: str = field(default_factory=lambda: _s("GTFS_CACHE_DIR", "/opt/gtfs_cache"))


# ── lakehouse ───────────────────────────────────────────────────────────
@dataclass(frozen=True)
class LakeConfig:
    catalog: str = field(default_factory=lambda: _s("CATALOG_NAME", "lakehouse"))
    nessie_uri: str = field(default_factory=lambda: _s("NESSIE_URI", "http://nessie:19120/iceberg/main"))
    s3_endpoint: str = field(default_factory=lambda: _s("S3_ENDPOINT", "http://minio:9000"))
    warehouse_bucket: str = field(default_factory=lambda: _s("WAREHOUSE_BUCKET", "lakehouse"))
    access_key: str = field(default_factory=lambda: _s("AWS_ACCESS_KEY_ID", "admin"))
    secret_key: str = field(default_factory=lambda: _s("AWS_SECRET_ACCESS_KEY", "password"))
    region: str = field(default_factory=lambda: _s("AWS_REGION", "us-east-1"))

    # fully-qualified table names
    @property
    def t_bronze_vp(self) -> str: return f"{self.catalog}.bronze.vehicle_positions_raw"
    @property
    def t_bronze_tu(self) -> str: return f"{self.catalog}.bronze.trip_updates_raw"
    @property
    def t_silver_vp(self) -> str: return f"{self.catalog}.silver.vehicle_positions"
    @property
    def t_silver_stu(self) -> str: return f"{self.catalog}.silver.trip_stop_predictions"
    @property
    def t_late(self) -> str: return f"{self.catalog}.silver.late_events"
    @property
    def t_quarantine(self) -> str: return f"{self.catalog}.silver.quarantine"
    @property
    def t_dim_routes(self) -> str: return f"{self.catalog}.silver.dim_routes"
    @property
    def t_dim_stops(self) -> str: return f"{self.catalog}.silver.dim_stops"
    @property
    def t_dim_trips(self) -> str: return f"{self.catalog}.silver.dim_trips"
    @property
    def t_schedule_stop_times(self) -> str: return f"{self.catalog}.silver.schedule_stop_times"
    @property
    def t_feed_versions(self) -> str: return f"{self.catalog}.silver.gtfs_feed_versions"
    @property
    def t_quality_runs(self) -> str: return f"{self.catalog}.ops.quality_runs"
    @property
    def t_compaction_log(self) -> str: return f"{self.catalog}.ops.compaction_log"


# ── pipeline rules ──────────────────────────────────────────────────────
@dataclass(frozen=True)
class PipelineConfig:
    watermark_minutes: int = field(default_factory=lambda: _i("WATERMARK_MINUTES", 10))
    max_null_trip_id_pct: float = field(default_factory=lambda: _f("QUALITY_MAX_NULL_TRIP_ID_PCT", 5.0))
    max_stale_pct: float = field(default_factory=lambda: _f("QUALITY_MAX_STALE_PCT", 25.0))
    # A vehicle report older than this when the feed published it is
    # stale. Measured p50=9s, p95=64s, max=1321s on the live feed.
    stale_threshold_seconds: int = field(default_factory=lambda: _i("STALE_THRESHOLD_SECONDS", 120))
    # A vehicle that implies >45 m/s (~100 mph) between consecutive pings has
    # either drifted or teleported. Flagged, never dropped — see README.
    gps_max_implied_speed_mps: float = field(default_factory=lambda: _f("GPS_MAX_IMPLIED_SPEED_MPS", 45.0))
    service_area_bbox: Tuple[float, float, float, float] = field(
        default_factory=lambda: _bbox("SERVICE_AREA_BBOX", "41.1,-73.6,43.0,-69.6")
    )
    # Only used if gtfs_feed_versions has no agency_timezone yet, which
    # means the static feed has not been loaded. The real value comes
    # from agency.txt, because a hardcoded zone is correct right up until
    # the repo is pointed at a different agency.
    fallback_timezone: str = field(default_factory=lambda: _s("FALLBACK_AGENCY_TIMEZONE", "America/New_York"))


KAFKA = KafkaConfig()
GTFS = GtfsConfig()
LAKE = LakeConfig()
PIPELINE = PipelineConfig()

__all__ = ["KAFKA", "GTFS", "LAKE", "PIPELINE",
           "KafkaConfig", "GtfsConfig", "LakeConfig", "PipelineConfig"]
