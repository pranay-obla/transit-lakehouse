# Quarantine event — captured from an actual run

Produced by:
    make quality-drill   # gate.py --simulate-degradation trip_id:0.4

The degradation is applied to an in-memory copy of a real bronze batch;
bronze itself is never modified. The record is tagged SIMULATED so it
cannot be confused with a live incident.

## silver.quarantine
```
"2c51aaa8:null_trip_id_pct","null_trip_id_pct","40.1908","5.0","23376","false","[SIMULATED trip_id:0.4] share of events with no trip_id; the feed losing trip association | observed 40.1908 vs threshold 5.0"
```

## ops.quality_runs — both runs, promote and quarantine
```
"2c51aaa8","min_row_count","23376.0","1.0","true","promote"
"2c51aaa8","null_vehicle_id_pct","0.0","1.0","true","promote"
"2c51aaa8","null_position_pct","0.0","5.0","true","promote"
"2c51aaa8","stale_pct","3.8202","25.0","true","promote"
"2c51aaa8","null_trip_id_pct","40.1908","5.0","false","quarantine"
"3f81be3b","min_row_count","23376.0","1.0","true","promote"
"3f81be3b","null_position_pct","0.0","5.0","true","promote"
"3f81be3b","null_vehicle_id_pct","0.0","1.0","true","promote"
"3f81be3b","stale_pct","3.8202","25.0","true","promote"
"3f81be3b","null_trip_id_pct","0.0","5.0","true","promote"
```

## a sample of the offending rows stored with the quarantine record
```json
"[{""agency"":""MBTA"",""bearing"":85.0,""current_status"":""IN_TRANSIT_TO"",""direction_id"":1,""entity_id"":""G-10139"",""event_timestamp"":""2026-08-27T23:16:32.000Z"",""feed_timestamp"":""2026-08-27T23:16:40.000Z"",""ingest_ts"":""2026-08-27T23:16:43.471Z"",""is_deleted"":false,""kafka_offset"":1549,""kafka_partition"":1,""kafka_timestamp"":""2026-08-27T23:16:43.473Z"",""kafka_topic"":""gtfsrt.vehicle_positions"",""latitude"":42.34885025024414,""longitude"":-71.09468841552734,""raw_pb_b64"":""CgdHLTEwMTM5InwKMwoQQURERUQtMTU4NDg4Mzk4MhIIMTk6MTY6MzUaCDIwMjYwODI3IAEqB0dyZWVuLUQwARIPDTllKUIVezCOwh0AAKpCIAIo0IrD1AZCFAoHRy0xMDEzORIJMzYwNi0zODkwWgoSBDM2MDYYBygBWgoSBDM4OTAYBygC"",""route_id"":""
```
