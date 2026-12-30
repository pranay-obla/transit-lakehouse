"""The Python decoder's half of producer/gtfsrt's BenchmarkDecodeAndEnvelope.

Same captured feeds, same work: parse, decode every entity, re-encode its
raw bytes, render the envelope. No network, no Kafka.

    python scripts/bench_python_decode.py
"""
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from ingest.gtfs_rt import decode_trip_updates, decode_vehicle_positions, parse_feed  # noqa: E402


def run(fixture, decoder, seconds=3.0):
    raw = (ROOT / "tests" / "fixtures" / fixture).read_bytes()
    n = records = 0
    start = time.perf_counter()
    while time.perf_counter() - start < seconds:
        items = list(decoder(parse_feed(raw)))
        for it in items:
            json.dumps({"schema_version": 1, "feed": "f", "agency": "MBTA", "ingest_ts": 1,
                        "feed_timestamp": it["record"]["feed_timestamp"],
                        "raw_pb_b64": it["raw_pb_b64"], "payload": it["record"]},
                       separators=(",", ":"))
        records, n = len(items), n + 1
    el = time.perf_counter() - start
    print(f"{fixture:24s} {el / n * 1e3:8.2f} ms/feed  {records * n / el:10.0f} records/s")


run("vehicle_positions.pb", decode_vehicle_positions)
run("trip_updates.pb", decode_trip_updates)
