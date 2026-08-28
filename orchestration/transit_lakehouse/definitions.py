"""Dagster assets, generated from orchestration/steps.py.

Each pipeline step becomes a software-defined asset, so the Dagster UI
shows the actual data lineage (bronze -> quality gate -> silver -> gold)
rather than a task graph that happens to run in that order.

Assets shell out to the same spark-submit / dbt commands the Makefile
uses. Reimplementing the jobs inside Dagster would make the orchestrator
load-bearing for correctness, and then nothing could be run or debugged
without it.
"""
# NB: no `from __future__ import annotations` here. Dagster inspects the
# `context` parameter's annotation at runtime, and PEP 563 turns it into
# the string "AssetExecutionContext", which fails Dagster's type check
# with a message that confusingly names the very type you supplied.
import subprocess
from datetime import datetime, timedelta, timezone
from typing import List

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Definitions,
    MetadataValue,
    ScheduleDefinition,
    asset,
    define_asset_job,
)

from orchestration.steps import STEPS, Step

# The quality gate exits 2 when it quarantines a batch. That is a
# successful run of the gate, not a failed one: the batch was correctly
# withheld and the pipeline is meant to keep going.
QUARANTINE_EXIT_CODE = 2


def _run(context: AssetExecutionContext, step: Step, date: str) -> dict:
    cmd = step.command(date)
    if step.runner == "transform":
        cmd = ["docker", "exec", "transform", *cmd]

    context.log.info("running: %s", " ".join(cmd))
    proc = subprocess.run(cmd, capture_output=True, text=True)
    tail = "\n".join((proc.stdout or "").splitlines()[-40:])

    if proc.returncode == QUARANTINE_EXIT_CODE and step.key == "quality_gate":
        context.log.warning("batch quarantined; downstream assets will see no new rows")
        return {"outcome": "quarantined", "log": tail}
    if proc.returncode != 0:
        context.log.error(proc.stderr[-4000:])
        raise RuntimeError(f"{step.key} failed with exit {proc.returncode}")
    return {"outcome": "ok", "log": tail}


def _build(step: Step):
    @asset(
        name=step.key,
        deps=[AssetKey(d) for d in step.deps],
        group_name=step.group,
        description=step.description,
        compute_kind="spark" if step.runner == "spark" else "dbt",
    )
    def _asset(context: AssetExecutionContext) -> None:
        # `step` is closed over rather than passed as a defaulted
        # parameter: Dagster inspects the signature to derive asset
        # inputs, and an extra parameter makes it reject the whole module.
        date = (datetime.now(timezone.utc)).strftime("%Y-%m-%d")
        result = _run(context, step, date)
        context.add_output_metadata({
            "outcome": result["outcome"],
            "date": date,
            "command": MetadataValue.md(f"```\n{' '.join(step.command(date))}\n```"),
            "log_tail": MetadataValue.md(f"```\n{result['log']}\n```"),
        })

    return _asset


assets: List = [_build(s) for s in STEPS]

pipeline_job = define_asset_job("transit_lakehouse_pipeline", selection="*")

# Every 15 minutes: long enough that a run finishes before the next
# starts on this hardware, short enough that gold is never badly stale.
pipeline_schedule = ScheduleDefinition(
    job=pipeline_job,
    cron_schedule="*/15 * * * *",
    execution_timezone="UTC",
)

defs = Definitions(
    assets=assets,
    jobs=[pipeline_job],
    schedules=[pipeline_schedule],
)
