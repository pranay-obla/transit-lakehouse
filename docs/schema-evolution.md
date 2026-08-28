# Schema evolution — captured from an actual run

The field is real: MBTA populates `multi_carriage_details` on GTFS-RT
VehiclePosition for multi-car trains (per-carriage occupancy, ~12% of
vehicles). The v1 decoder does not emit it, so adding it is a genuine
schema change against a live feed, not an invented column.

Reproduce with `make evolve`.

```
schema evolution — lakehouse.bronze.vehicle_positions_raw
  before   columns=32  data_files=11  records=68215  snapshots=1
  column already present — leaving it alone (pass --reset to drop and re-add, which DELETES its data)
  1. ALTER TABLE ADD COLUMN
     (already applied — showing the resulting state)
     after  columns=32  data_files=11  records=68215  snapshots=1
     [PASS] metadata-only: no data files rewritten (11 -> 11)
  2. partitions written before the column existed
     v1 rows: 66,577 (0 non-null in `multi_carriage_details`)
     v2 rows: 1,638 (165 non-null in `multi_carriage_details`)
     [PASS] rows written before the column existed read as NULL, not as an error
     [PASS] rows written after it carry real data, in the same table, with no migration
  3. schema as Iceberg now records it
+----------------------+------------------------------------------------------------------------------------------------------------+----------------------------------------------+
|col_name              |data_type                                                                                                   |comment                                       |
+----------------------+------------------------------------------------------------------------------------------------------------+----------------------------------------------+
|multi_carriage_details|array<struct<id:string,label:string,carriage_sequence:int,occupancy_status:string,occupancy_percentage:int>>|MBTA GTFS-RT extension: per-carriage occupancy|
+----------------------+------------------------------------------------------------------------------------------------------------+----------------------------------------------+
  to populate it
     1. set INCLUDE_CARRIAGE_DETAILS=true in .env
```

## What a v2 row carries — real Green Line trains
```
"G-10088","2","3682","NO_DATA_AVAILABLE"
"G-10217","2","3888","NO_DATA_AVAILABLE"
"G-10296","2","3712","NO_DATA_AVAILABLE"
"G-10260","2","3696","NO_DATA_AVAILABLE"
"G-10104","2","3610","NO_DATA_AVAILABLE"
```

## Why nothing downstream broke

The dbt models select named columns and never `SELECT *` into a fixed
contract, so a new column is invisible to them until a model asks for
it. Iceberg resolves columns by field ID rather than by position, which
is why old files read back correctly instead of shifting every column
one to the left the way a positional Hive schema would.
