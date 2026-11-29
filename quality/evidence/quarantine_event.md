# Quarantine event — captured from an actual run

Produced by:

    make quality-drill        # gate.py --simulate-degradation trip_id:0.4
    make quality              # the same batch, undegraded

The degradation is applied to an in-memory copy of a real bronze batch;
bronze itself is never modified. The record is tagged `SIMULATED` so it
cannot be confused with a live incident.

Two runs over the identical 29,824-row batch, so the only thing that
differs is the injected failure.

## The failing run — `1ad5bc66`

```
quality gate — bronze -> silver
  batch  2026-08-27  (29,824 rows, run 1ad5bc66)
  SIMULATED DEGRADATION: trip_id:0.4 (in-memory only; bronze is untouched)

    [FAIL] null_trip_id_pct       observed    40.1723  <= 5.0
    [PASS] stale_pct              observed     3.9130  <= 25.0
    [PASS] null_position_pct      observed     0.0000  <= 5.0
    [PASS] null_vehicle_id_pct    observed     0.0000  <= 1.0
    [PASS] min_row_count          observed 29824.0000  >= 1.0

  QUARANTINED — 1 check(s) failed; batch withheld from silver, pipeline continues
```

## The clean run — `9df730a1`

```
quality gate — bronze -> silver
  batch  2026-08-27  (29,824 rows, run 9df730a1)

    [PASS] null_trip_id_pct       observed     0.0000  <= 5.0
    [PASS] stale_pct              observed     3.9130  <= 25.0
    [PASS] null_position_pct      observed     0.0000  <= 5.0
    [PASS] null_vehicle_id_pct    observed     0.0000  <= 1.0
    [PASS] min_row_count          observed 29824.0000  >= 1.0

  PROMOTED — all checks passed
```

The real `null_trip_id_pct` on this batch is **0.0** and the real
`stale_pct` is **3.913**. The gate is not passing because the thresholds
are generous; it is passing because the data is clean, and the drill
shows what it does when it isn't.

## `silver.quarantine`

```
quarantine_id,failed_check,observed,threshold,row_count,released
1ad5bc66:null_trip_id_pct,null_trip_id_pct,40.1723,5.0,29824,false
```

`released = false`. A quarantined batch does not drain back into silver
on its own — releasing it is a deliberate act (`gate.py --release`),
which is what makes the table an audit trail rather than a dead-letter
queue nobody reads.

## `ops.quality_runs` — every check of both runs, promote and quarantine

```
run_id,check_name,metric,threshold,passed,action
1ad5bc66,min_row_count,29824.0,1.0,true,promote
1ad5bc66,null_position_pct,0.0,5.0,true,promote
1ad5bc66,null_trip_id_pct,40.1723,5.0,false,quarantine
1ad5bc66,null_vehicle_id_pct,0.0,1.0,true,promote
1ad5bc66,stale_pct,3.913,25.0,true,promote
9df730a1,min_row_count,29824.0,1.0,true,promote
9df730a1,null_position_pct,0.0,5.0,true,promote
9df730a1,null_trip_id_pct,0.0,5.0,true,promote
9df730a1,null_vehicle_id_pct,0.0,1.0,true,promote
9df730a1,stale_pct,3.913,25.0,true,promote
```

Every check of every run is recorded, passing ones included. A gate that
only logs its failures cannot answer "was this check even running last
Tuesday?", which is the question that actually gets asked after a bad
number ships.

## Sample rows

The quarantine record also stores a JSON sample of the offending rows,
each carrying its original protobuf bytes in `raw_pb_b64`, so a batch can
be inspected — or re-decoded — long after the live feed window has moved
on. It is omitted from the committed dashboard snapshot
(`serving/export_snapshot.py`), which has no use for base64 payloads.
