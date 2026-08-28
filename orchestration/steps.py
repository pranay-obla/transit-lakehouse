"""The pipeline, defined once, in one place.

Both orchestrators read this. Dagster turns each step into an asset;
Airflow turns each step into a task and wires the same dependencies.
Neither of them owns the definition.

That matters more than it looks. The usual failure mode with two
orchestrators is that the Airflow DAG and the Dagster job drift -- a step
gets an argument in one and not the other, and the two produce subtly
different tables that nobody reconciles until a number is wrong in a
meeting. Here there is nothing to drift: adding a step to this list adds
it to both graphs.

Every step is a spark-submit invocation of a module that also runs
standalone from the Makefile, so nothing in the pipeline is reachable
*only* through an orchestrator.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional

SPARK_SUBMIT = ["/opt/spark/bin/spark-submit", "--master", "local[*]"]
APP_ROOT = "/opt/app"


@dataclass(frozen=True)
class Step:
    key: str
    module: Optional[str]                  # path under /opt/app, or None for shell steps
    description: str
    deps: List[str] = field(default_factory=list)
    args: List[str] = field(default_factory=list)
    # dbt/soda steps run in the transform container, not the spark one
    runner: str = "spark"
    shell: Optional[List[str]] = None
    # Flag this step uses for the run date, if any. Explicit rather than
    # inferred from the step key: the previous key-based special case
    # silently handed --date to a script that wanted --batch-date.
    date_flag: Optional[str] = None
    group: str = "pipeline"

    def command(self, date: Optional[str] = None) -> List[str]:
        if self.shell is not None:
            return [a.replace("{{date}}", date or "") for a in self.shell]
        cmd = SPARK_SUBMIT + [f"{APP_ROOT}/{self.module}"] + list(self.args)
        if self.date_flag and date:
            cmd += [self.date_flag, date]
        return cmd


STEPS: List[Step] = [
    Step(
        key="static_gtfs_dimensions",
        module="ingest/static_gtfs_loader.py",
        description="Load the static GTFS releases as SCD Type 2 dimensions and "
                    "the scheduled timetable. Safe to re-run: already-registered "
                    "releases are skipped.",
        args=["--versions", "3"],
        group="dimensions",
    ),
    Step(
        key="bronze_ingest",
        module="streaming/bronze_ingest.py",
        description="Drain everything currently in Kafka into the bronze tables.",
        args=["--once"],
        group="bronze",
    ),
    Step(
        key="quality_gate",
        module="quality/gate.py",
        description="Evaluate the bronze batch. A failing batch is quarantined "
                    "and the run continues; it is not promoted to silver.",
        deps=["bronze_ingest"],
        date_flag="--date",
        group="quality",
    ),
    Step(
        key="silver_vehicle_positions",
        module="streaming/silver_dedup_join.py",
        description="Deduplicate, classify late arrivals, flag GPS outliers, and "
                    "join to the schedule in force on the event's service date.",
        deps=["quality_gate", "static_gtfs_dimensions"],
        date_flag="--batch-date",
        group="silver",
    ),
    Step(
        key="silver_trip_predictions",
        module="streaming/silver_trip_updates.py",
        description="Explode stop_time_updates and keep the latest prediction per stop.",
        deps=["quality_gate", "static_gtfs_dimensions"],
        date_flag="--batch-date",
        group="silver",
    ),
    Step(
        key="dbt_gold",
        module=None,
        runner="transform",
        shell=["dbt", "run", "--profiles-dir", f"{APP_ROOT}/dbt", "--project-dir", f"{APP_ROOT}/dbt"],
        description="Build the gold models: on-time performance, headway, dwell, bunching.",
        deps=["silver_vehicle_positions", "silver_trip_predictions"],
        group="gold",
    ),
    Step(
        key="dbt_test",
        module=None,
        runner="transform",
        shell=["dbt", "test", "--profiles-dir", f"{APP_ROOT}/dbt", "--project-dir", f"{APP_ROOT}/dbt"],
        description="Assert the SCD2 invariants and the gold contracts.",
        deps=["dbt_gold"],
        group="quality",
    ),
    Step(
        key="compaction",
        module="streaming/maintenance.py",
        description="rewrite_data_files, rewrite_manifests, expire_snapshots. "
                    "Runs last so it never competes with a write.",
        args=["--all"],
        deps=["dbt_test"],
        group="maintenance",
    ),
]

BY_KEY = {s.key: s for s in STEPS}
