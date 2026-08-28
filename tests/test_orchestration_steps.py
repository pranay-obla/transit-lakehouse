"""The orchestration graph must match the code it invokes.

Both orchestrators are generated from steps.py, so a step whose command
does not match its module's actual CLI fails identically in Dagster and
Airflow -- and only at runtime. These checks catch it at test time.

This is not hypothetical: a key-based special case once handed --date to
a script that only accepts --batch-date.
"""
from __future__ import annotations

import pathlib
import re

from orchestration.steps import BY_KEY, STEPS

REPO = pathlib.Path(__file__).resolve().parents[1]


def test_every_step_key_is_unique():
    keys = [s.key for s in STEPS]
    assert len(keys) == len(set(keys))


def test_every_dependency_exists():
    for step in STEPS:
        for dep in step.deps:
            assert dep in BY_KEY, f"{step.key} depends on unknown step {dep}"


def test_dependency_graph_is_acyclic():
    seen, done = set(), set()

    def visit(key):
        assert key not in seen, f"cycle through {key}"
        if key in done:
            return
        seen.add(key)
        for dep in BY_KEY[key].deps:
            visit(dep)
        seen.discard(key)
        done.add(key)

    for step in STEPS:
        visit(step.key)


def test_spark_steps_point_at_files_that_exist():
    for step in STEPS:
        if step.module:
            assert (REPO / step.module).is_file(), f"{step.key} -> missing {step.module}"


def test_declared_date_flag_is_accepted_by_the_module():
    """The exact bug this file exists for."""
    for step in STEPS:
        if not (step.module and step.date_flag):
            continue
        source = (REPO / step.module).read_text()
        assert f'"{step.date_flag}"' in source, (
            f"{step.key} passes {step.date_flag} but {step.module} does not define it"
        )


def test_declared_args_are_accepted_by_the_module():
    for step in STEPS:
        if not step.module:
            continue
        source = (REPO / step.module).read_text()
        for arg in step.args:
            if arg.startswith("--"):
                assert f'"{arg}"' in source, (
                    f"{step.key} passes {arg} but {step.module} does not define it"
                )


def test_commands_are_fully_formed():
    for step in STEPS:
        cmd = step.command("2026-08-27")
        assert cmd and all(isinstance(c, str) and c for c in cmd)
        if step.runner == "spark":
            assert cmd[0].endswith("spark-submit")
        assert not any(re.search(r"\{\{.*\}\}", c) for c in cmd), \
            f"{step.key} left an untemplated placeholder: {cmd}"


def test_scd2_closeout_is_guarded_against_inverted_windows():
    """The close-out must never stamp valid_to before valid_from.

    Applying a release onto a dimension already holding a newer version
    (which --force does) produced 1,953 inverted windows before this
    guard existed.
    """
    src = (REPO / "ingest" / "static_gtfs_loader.py").read_text()
    assert "t.valid_from < DATE" in src, "MERGE close-out is missing its valid_from guard"
    assert "AND valid_from < DATE" in src, "UPDATE close-out is missing its valid_from guard"
