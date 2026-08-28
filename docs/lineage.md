# Lineage — captured from an actual run

OpenLineage listener on Spark, collected by Marquez. Produced by
running `make up-lineage` and then any Spark job; the listener is
attached only when the collector actually answers, so a missing
Marquez cannot take the pipeline down.

UI at http://localhost:3000 (Marquez API on 5010 — port 5000 belongs
to AirPlay Receiver on macOS).

## Jobs and the datasets they touch

```
datasets discovered in the Iceberg catalog namespace:
    bronze.vehicle_positions_raw
    silver.dim_routes
    silver.dim_stops
    silver.dim_trips
    silver.late_events
    silver.vehicle_positions


job: silver_dedup_join.write_delta.lakehouse_silver_vehicle_positions
   reads  bronze/vehicle_positions_raw
   reads  silver/dim_routes
   reads  silver/dim_stops
   reads  silver/dim_trips
   reads  silver/vehicle_positions
   writes silver/vehicle_positions

job: silver_dedup_join.append_data.lakehouse_silver_late_events
   reads  bronze/vehicle_positions_raw
   writes silver/late_events
```

The MERGE job reads bronze plus all three SCD2 dimensions *and* its
own target table — which is what an upsert genuinely does, and is
visible here rather than having to be inferred from the code.
