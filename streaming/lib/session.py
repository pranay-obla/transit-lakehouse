"""SparkSession wiring for Iceberg-on-Nessie-on-MinIO.

One place to get a correctly configured session, because getting any one
of these ~15 settings wrong produces an error message that points
somewhere else entirely.
"""
from __future__ import annotations

import logging
import os
import socket
from typing import Optional
from urllib.parse import urlparse

from pyspark.sql import SparkSession

from common.config import LAKE

log = logging.getLogger(__name__)


def _lineage_reachable(url: Optional[str], timeout: float = 1.0) -> bool:
    """True only if an OpenLineage collector is actually accepting connections.

    The listener runs on Spark's async event queue, and an emit failure
    there propagates through tryOrStopSparkContext and kills the job. A
    lineage backend that is merely absent — which is the normal case when
    the `lineage` profile is not running — must never be able to do that,
    so the listener is not attached at all unless the endpoint answers.
    """
    if not url:
        return False
    parsed = urlparse(url)
    host, port = parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80)
    if not host:
        return False
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        log.warning("openlineage endpoint %s unreachable — lineage disabled for this run", url)
        return False


def build_spark(
    app_name: str,
    *,
    shuffle_partitions: int = 8,
    extra: Optional[dict] = None,
    openlineage: bool = True,
) -> SparkSession:
    """Return a SparkSession pointed at the lakehouse catalog.

    shuffle_partitions defaults to 8 rather than Spark's 200: this runs
    in a 2.6 GB container against a few hundred thousand rows, where 200
    partitions means 200 tiny files per write and a compaction problem we
    created ourselves.
    """
    cat = LAKE.catalog

    conf = {
        # ── iceberg + nessie REST catalog ──────────────────────────────
        "spark.sql.extensions":
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        f"spark.sql.catalog.{cat}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{cat}.type": "rest",
        f"spark.sql.catalog.{cat}.uri": LAKE.nessie_uri,
        f"spark.sql.catalog.{cat}.warehouse": "warehouse",
        f"spark.sql.catalog.{cat}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"spark.sql.catalog.{cat}.s3.endpoint": LAKE.s3_endpoint,
        f"spark.sql.catalog.{cat}.s3.path-style-access": "true",
        f"spark.sql.catalog.{cat}.s3.access-key-id": LAKE.access_key,
        f"spark.sql.catalog.{cat}.s3.secret-access-key": LAKE.secret_key,
        f"spark.sql.catalog.{cat}.client.region": LAKE.region,
        "spark.sql.defaultCatalog": cat,

        # ── sizing for a laptop container ──────────────────────────────
        "spark.sql.shuffle.partitions": str(shuffle_partitions),
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.driver.memory": "2g",
        "spark.driver.maxResultSize": "512m",
        "spark.local.dir": os.getenv("SPARK_LOCAL_DIRS", "/tmp/spark-local"),

        # ── streaming ──────────────────────────────────────────────────
        # Iceberg streaming writes commit per micro-batch; keeping the
        # trigger interval honest keeps the file count sane.
        "spark.sql.streaming.metricsEnabled": "true",
        "spark.sql.streaming.stateStore.providerClass":
            "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",

        # Timestamps are all UTC end to end. Anything else and the
        # "as of the event's date" SCD2 join silently drifts by hours.
        "spark.sql.session.timeZone": "UTC",
    }

    if openlineage and _lineage_reachable(os.getenv("OPENLINEAGE_URL")):
        conf.update({
            "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener",
            "spark.openlineage.transport.type": "http",
            "spark.openlineage.transport.url": os.environ["OPENLINEAGE_URL"],
            "spark.openlineage.namespace": os.getenv("OPENLINEAGE_NAMESPACE", "transit-lakehouse"),
            # Never let a lineage outage take the pipeline down with it.
            "spark.openlineage.transport.timeoutInMillis": "5000",
            "spark.openlineage.facets.disabled": "[spark_unknown;spark.logicalPlan]",
        })

    conf.update(extra or {})

    builder = SparkSession.builder.appName(app_name)
    for k, v in conf.items():
        builder = builder.config(k, v)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    log.info("spark %s ready | catalog=%s -> %s", spark.version, cat, LAKE.nessie_uri)
    return spark


def ensure_namespaces(spark: SparkSession, *namespaces: str) -> None:
    for ns in namespaces:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {LAKE.catalog}.{ns}")
        log.info("namespace ready: %s.%s", LAKE.catalog, ns)
