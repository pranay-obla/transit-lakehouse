"""Quality gate on the bronze -> silver promotion.

The rule that matters: a failing batch is quarantined, not dropped, and
the pipeline keeps running. Failing the whole job on bad input means one
malformed 30-second window stops every downstream table for everyone,
and the on-call response is invariably to disable the check.

So a batch that trips a threshold is:
  1. written whole to silver.quarantine with the metric that failed,
     the threshold, and a sample of the offending rows
  2. recorded in ops.quality_runs with action='quarantine'
  3. skipped for promotion — and the next batch is evaluated normally

Releasing a quarantined batch is a deliberate act (`--release`), which is
what makes the quarantine table an audit trail rather than a dead-letter
queue nobody reads.

Thresholds live in .env so tightening one is a config change, not a
code change.
"""
from __future__ import annotations

import argparse
import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Callable, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import LAKE, PIPELINE
from streaming.lib.session import build_spark
from streaming.lib.tables import align_to_table

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("quality_gate")

GREEN, RED, YELLOW, BOLD, OFF = "\033[32m", "\033[31m", "\033[33m", "\033[1m", "\033[0m"


@dataclass
class Check:
    name: str
    description: str
    # returns the observed metric for a batch
    metric: Callable[[DataFrame], float]
    threshold: float
    comparator: str = "<="          # observed <comparator> threshold passes
    # rows that individually violate the check, for the quarantine sample
    offenders: Optional[Callable[[DataFrame], DataFrame]] = None

    def evaluate(self, df: DataFrame) -> tuple[float, bool]:
        observed = self.metric(df)
        passed = observed <= self.threshold if self.comparator == "<=" else observed >= self.threshold
        return observed, passed


def _pct(df: DataFrame, condition) -> float:
    total = df.count()
    if total == 0:
        return 0.0
    return round(100.0 * df.filter(condition).count() / total, 4)


def build_checks() -> List[Check]:
    return [
        Check(
            name="null_trip_id_pct",
            description="share of events with no trip_id; the feed losing trip association",
            metric=lambda df: _pct(df, F.col("trip_id").isNull()),
            threshold=PIPELINE.max_null_trip_id_pct,
            offenders=lambda df: df.filter(F.col("trip_id").isNull()),
        ),
        Check(
            name="stale_pct",
            description="share of vehicle reports older than the staleness threshold when published",
            metric=lambda df: _pct(
                df,
                (F.col("feed_timestamp").cast("long") - F.col("event_timestamp").cast("long"))
                > PIPELINE.stale_threshold_seconds,
            ),
            threshold=PIPELINE.max_stale_pct,
        ),
        Check(
            name="null_position_pct",
            description="share of events with no usable coordinates",
            metric=lambda df: _pct(df, F.col("latitude").isNull() | F.col("longitude").isNull()),
            threshold=5.0,
            offenders=lambda df: df.filter(F.col("latitude").isNull() | F.col("longitude").isNull()),
        ),
        Check(
            name="null_vehicle_id_pct",
            description="share of events with no vehicle_id; these cannot be deduplicated at all",
            metric=lambda df: _pct(df, F.col("vehicle_id").isNull()),
            threshold=1.0,
            offenders=lambda df: df.filter(F.col("vehicle_id").isNull()),
        ),
        Check(
            name="min_row_count",
            description="a suspiciously empty batch usually means the feed died, not that transit stopped",
            metric=lambda df: float(df.count()),
            threshold=1.0,
            comparator=">=",
        ),
    ]


def degrade(batch: DataFrame, spec: str) -> DataFrame:
    """Corrupt a real batch in memory to exercise the quarantine path.

    A gate nobody has watched fail is a gate nobody knows works. Real
    feeds do degrade this way -- an upstream AVL outage drops trip
    association across a whole window -- but not on demand, so this
    reproduces it from real rows.

    Nothing synthetic is written to bronze; only the in-memory copy the
    gate evaluates is altered, and the resulting quarantine record is
    tagged SIMULATED so it can never be mistaken for a live incident.

    spec is `field:fraction`, e.g. `trip_id:0.4`.
    """
    field, fraction = spec.split(":")
    frac = float(fraction)
    return batch.withColumn(
        field,
        F.when(F.rand(seed=42) < F.lit(frac), F.lit(None).cast("string")).otherwise(F.col(field)),
    )


def load_batch(spark: SparkSession, date: str, hour: Optional[int]) -> DataFrame:
    df = spark.table(LAKE.t_bronze_vp).filter(F.to_date("ingest_ts") == F.lit(date))
    if hour is not None:
        df = df.filter(F.hour("ingest_ts") == hour)
    return df


def record_run(spark: SparkSession, run_id: str, gate: str, window, rows: int,
               results: list) -> None:
    lo, hi = window
    payload = [
        (run_id, datetime.utcnow(), gate, LAKE.t_bronze_vp, lo, hi,
         c.name, float(observed), float(c.threshold), c.comparator,
         bool(passed), action, int(rows), c.description)
        for c, observed, passed, action in results
    ]
    df = spark.createDataFrame(
        payload,
        "run_id string, run_at timestamp, gate string, source_table string, "
        "window_start timestamp, window_end timestamp, check_name string, "
        "metric_value double, threshold double, comparator string, passed boolean, "
        "action string, row_count bigint, details string",
    )
    align_to_table(spark, df, LAKE.t_quality_runs).writeTo(LAKE.t_quality_runs).append()


def quarantine(spark: SparkSession, run_id: str, batch: DataFrame, window,
               failed: List[tuple], simulate: Optional[str] = None) -> None:
    lo, hi = window
    rows = batch.count()
    for check, observed, _passed, _action in failed:
        sample_df = check.offenders(batch) if check.offenders else batch
        sample = [json.loads(r) for r in
                  sample_df.limit(20).toJSON().collect()]
        payload = [(
            f"{run_id}:{check.name}", datetime.utcnow(), LAKE.t_bronze_vp, lo, hi,
            check.name, float(observed), float(check.threshold), int(rows),
            json.dumps(sample, default=str)[:900_000], False, None,
            (f"[SIMULATED {simulate}] " if simulate else "")
            + f"{check.description} | observed {observed} vs threshold {check.threshold}",
        )]
        df = spark.createDataFrame(
            payload,
            "quarantine_id string, quarantined_at timestamp, source_table string, "
            "batch_window_start timestamp, batch_window_end timestamp, failed_check string, "
            "observed_value double, threshold_value double, row_count bigint, "
            "sample_rows_json string, released boolean, released_at timestamp, notes string",
        )
        align_to_table(spark, df, LAKE.t_quarantine).writeTo(LAKE.t_quarantine).append()
        log.warning("quarantined batch under %s: %s", check.name, check.description)


def run_gate(spark: SparkSession, date: str, hour: Optional[int], promote: bool,
             simulate: Optional[str] = None) -> int:
    batch = load_batch(spark, date, hour)
    if simulate:
        batch = degrade(batch, simulate)
    batch = batch.cache()
    rows = batch.count()
    run_id = str(uuid.uuid4())[:8]

    bounds = batch.select(F.min("ingest_ts").alias("lo"), F.max("ingest_ts").alias("hi")).collect()[0]
    window = (bounds["lo"], bounds["hi"])

    print(f"\n{BOLD}quality gate — bronze -> silver{OFF}")
    print(f"  batch  {date}{f' hour {hour}' if hour is not None else ''}  "
          f"({rows:,} rows, run {run_id})")
    if simulate:
        print(f"  {YELLOW}SIMULATED DEGRADATION{OFF}: {simulate} "
              f"(in-memory only; bronze is untouched)")
    print()

    results = []
    failed = []
    for check in build_checks():
        observed, passed = check.evaluate(batch)
        action = "promote" if passed else "quarantine"
        results.append((check, observed, passed, action))
        if not passed:
            failed.append((check, observed, passed, action))
        mark = f"{GREEN}PASS{OFF}" if passed else f"{RED}FAIL{OFF}"
        print(f"    [{mark}] {check.name:<22} observed {observed:>10.4f}  "
              f"{check.comparator} {check.threshold}")

    record_run(spark, run_id, "bronze_to_silver", window, rows, results)

    if failed:
        quarantine(spark, run_id, batch, window, failed, simulate)
        print(f"\n  {YELLOW}QUARANTINED{OFF} — {len(failed)} check(s) failed; "
              f"batch withheld from silver, pipeline continues\n")
        batch.unpersist()
        return 2

    print(f"\n  {GREEN}PROMOTED{OFF} — all checks passed\n")
    if promote:
        from streaming.silver_dedup_join import process_batch
        process_batch(spark, batch)
    batch.unpersist()
    return 0


def release(spark: SparkSession, quarantine_id: str) -> int:
    """Mark a quarantined batch as released after a human looked at it."""
    spark.sql(f"""
        UPDATE {LAKE.t_quarantine}
        SET released = true, released_at = current_timestamp()
        WHERE quarantine_id = '{quarantine_id}'
    """)
    log.info("released %s — replay it with `make backfill DATE=...`", quarantine_id)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="bronze -> silver quality gate")
    ap.add_argument("--date", required=True)
    ap.add_argument("--hour", type=int)
    ap.add_argument("--promote", action="store_true",
                    help="run the silver transform when the gate passes")
    ap.add_argument("--release", help="mark a quarantine_id as released")
    ap.add_argument("--simulate-degradation", metavar="FIELD:FRACTION",
                    help="null out FRACTION of FIELD in memory to exercise the "
                         "quarantine path, e.g. trip_id:0.4. Bronze is not modified.")
    args = ap.parse_args()

    spark = build_spark("quality_gate")
    rc = release(spark, args.release) if args.release else \
        run_gate(spark, args.date, args.hour, args.promote, args.simulate_degradation)
    spark.stop()
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
