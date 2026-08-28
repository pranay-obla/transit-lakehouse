"""Proof for hard part #1: replaying a day changes nothing.

Runs the backfill twice over the same bronze partition and compares
silver before and after. The claim is stronger than "the row count did
not change", which any INSERT-then-dedup would also satisfy:

  1. row_count identical
  2. content_checksum identical  (same rows, same values)
  3. the second pass writes ZERO added and ZERO deleted records

(3) is the one that matters. It means the MERGE recognised every row as
unchanged and skipped it, so Iceberg produced no new data files at all.
A pipeline that rewrote identical content with a fresh processed_at
would pass (1) and (2) and still double the storage of every replay.

Output goes to the README verbatim.
"""
from __future__ import annotations

import argparse
import logging
import time

from common.config import LAKE
from streaming.backfill import snapshot_state
from streaming.lib.session import build_spark
from streaming.silver_dedup_join import run_batch

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(message)s")
log = logging.getLogger("prove_idempotent")

GREEN, RED, BOLD, OFF = "\033[32m", "\033[31m", "\033[1m", "\033[0m"


def _fmt(state: dict) -> str:
    return (f"rows={state['row_count']:>8}  vehicles={state['vehicles']:>5}  "
            f"checksum={state['content_checksum']}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="ingest date to replay, YYYY-MM-DD")
    args = ap.parse_args()

    spark = build_spark("prove_idempotent", openlineage=False)
    date = args.date

    print(f"\n{BOLD}idempotent backfill proof — {LAKE.t_silver_vp} for {date}{OFF}\n")

    # ── pass 1 ──────────────────────────────────────────────────────────
    t0 = time.time()
    s1 = run_batch(spark, date, None)
    before = snapshot_state(spark, date)
    print(f"  pass 1  {_fmt(before)}   ({time.time() - t0:.1f}s)")
    print(f"          snapshot {before.get('snapshot_id')}  "
          f"added_records={before.get('added_records')}  "
          f"deleted_records={before.get('deleted_records')}")

    # ── pass 2: identical input, identical code path ────────────────────
    t0 = time.time()
    s2 = run_batch(spark, date, None)
    after = snapshot_state(spark, date)
    print(f"  pass 2  {_fmt(after)}   ({time.time() - t0:.1f}s)")
    print(f"          snapshot {after.get('snapshot_id')}  "
          f"added_records={after.get('added_records')}  "
          f"deleted_records={after.get('deleted_records')}")

    # ── verdict ─────────────────────────────────────────────────────────
    checks = [
        ("row count unchanged", before["row_count"] == after["row_count"],
         f"{before['row_count']} -> {after['row_count']}"),
        ("content checksum unchanged", before["content_checksum"] == after["content_checksum"],
         f"{before['content_checksum']} -> {after['content_checksum']}"),
        ("second pass added no records", after.get("added_records", 0) == 0,
         f"added_records={after.get('added_records')}"),
        ("second pass deleted no records", after.get("deleted_records", 0) == 0,
         f"deleted_records={after.get('deleted_records')}"),
        ("both passes read the same bronze rows", s1["raw"] == s2["raw"],
         f"{s1['raw']} vs {s2['raw']}"),
    ]

    print(f"\n{BOLD}  checks{OFF}")
    ok = True
    for name, passed, detail in checks:
        mark = f"{GREEN}PASS{OFF}" if passed else f"{RED}FAIL{OFF}"
        print(f"    [{mark}] {name:<38} {detail}")
        ok &= passed

    print(f"\n  {'IDEMPOTENT' if ok else 'NOT IDEMPOTENT'}\n")
    spark.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
