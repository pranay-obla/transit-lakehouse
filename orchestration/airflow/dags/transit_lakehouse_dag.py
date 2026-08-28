"""Airflow DAG, generated from orchestration/steps.py.

Same steps, same dependencies, same commands as the Dagster job -- see
orchestration/steps.py for why the definition lives outside both.

Tasks reach the Spark and transform containers through `docker exec`,
which is why the Airflow service mounts the Docker socket. In a real
deployment this would be a KubernetesPodOperator or a SparkSubmitOperator
against a cluster; the shape of the graph is the part that transfers.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

sys.path.insert(0, "/opt/app")
from orchestration.steps import STEPS  # noqa: E402

QUARANTINE_EXIT_CODE = 2

default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "depends_on_past": False,
}

with DAG(
    dag_id="transit_lakehouse",
    description="GTFS-RT -> bronze -> silver -> gold, with a quality gate",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,          # the box cannot run two Spark jobs at once
    tags=["lakehouse", "iceberg", "gtfs"],
) as dag:

    tasks = {}
    for step in STEPS:
        container = "spark" if step.runner == "spark" else "transform"
        cmd = " ".join(step.command("{{ ds }}"))

        if step.key == "quality_gate":
            # Exit 2 means "quarantined", which is a correct outcome and
            # must not fail the DAG run.
            bash = (f"docker exec {container} {cmd}; rc=$?; "
                    f"if [ $rc -eq {QUARANTINE_EXIT_CODE} ]; then "
                    f"echo 'batch quarantined; continuing'; exit 0; fi; exit $rc")
        else:
            bash = f"docker exec {container} {cmd}"

        tasks[step.key] = BashOperator(
            task_id=step.key,
            bash_command=bash,
            doc_md=step.description,
        )

    for step in STEPS:
        for dep in step.deps:
            tasks[dep] >> tasks[step.key]
