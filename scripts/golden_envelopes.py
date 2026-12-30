"""Write the exact Kafka records the Python producer emitted, as golden files.

The Go producer replaced ingest/producer.py. This is the reference it is
held to: for the captured real feeds in tests/fixtures/, every key and
every value byte the Go code produces must equal what this script writes.
producer/gtfsrt's tests read these files; CI regenerates them from the
Python decoder and fails if they differ from what is committed, so the
reference cannot quietly drift either.

The envelope below is ingest/producer.py's `poll_once` envelope verbatim,
with the one input that varies per run -- the producer's wall clock --
pinned to a constant.

    python scripts/golden_envelopes.py            # rewrite producer/testdata/
    python scripts/golden_envelopes.py --check    # exit 1 if they differ
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from ingest.gtfs_rt import (  # noqa: E402
    decode_trip_updates,
    decode_vehicle_positions,
    parse_feed,
    schema_version,
)

FIXTURES = ROOT / "tests" / "fixtures"
OUT = ROOT / "producer" / "testdata"
INGEST_TS = 1_700_000_000_000  # the only per-run input, pinned
AGENCY = "MBTA"

EDGE = OUT / "edge_cases.pb"


def build_edge_feed() -> bytes:
    """A synthetic feed for the paths the real captures never reach.

    Not MBTA data: it exists only to pin the encoder and decoder on edge
    cases -- non-ASCII and control characters, Python's exponent and -0.0
    float spellings, vehicles with no trip or no vehicle id, bearing set to
    0 versus not set, a deleted entity, partial stop-time updates.
    """
    from google.transit import gtfs_realtime_pb2 as pb

    f = pb.FeedMessage()
    f.header.gtfs_realtime_version = "2.0"
    f.header.timestamp = 1_700_000_123

    e = f.entity.add(id="vp-unicode")
    v = e.vehicle
    v.vehicle.id = "y1234"
    v.vehicle.label = 'Caf\u00e9 \u2014 "Kendall/MIT" \\ \U0001F687\t\x01\x7f'
    v.timestamp = 1_700_000_100
    v.position.latitude = 42.3601
    v.position.longitude = -71.0589
    v.position.bearing = 0.0            # set to zero: must not read as null
    v.position.speed = 1e-05            # Python spells this 1e-05
    v.position.odometer = 1e16          # and this 1e+16
    v.current_status = pb.VehiclePosition.STOPPED_AT
    v.congestion_level = pb.VehiclePosition.STOP_AND_GO
    v.occupancy_status = pb.VehiclePosition.FEW_SEATS_AVAILABLE
    v.occupancy_percentage = 0
    v.stop_id = "place-knncl"
    v.current_stop_sequence = 0
    v.trip.trip_id = "T\u00fcbingen-1"
    v.trip.route_id = "Red"
    v.trip.direction_id = 0
    v.trip.schedule_relationship = pb.TripDescriptor.ADDED
    c = v.multi_carriage_details.add()
    c.id = "c1"
    c.carriage_sequence = 1             # label and occupancy left unset

    e = f.entity.add(id="vp-bare")      # no vehicle descriptor, no trip, no position
    e.vehicle.timestamp = 1_700_000_101

    e = f.entity.add(id="vp-empty-id", is_deleted=True)
    e.vehicle.vehicle.id = ""           # set but empty: key falls back to entity id
    e.vehicle.position.latitude = -0.0
    e.vehicle.position.longitude = 180.0
    e.vehicle.position.speed = 12.5

    e = f.entity.add(id="tu-partial")
    tu = e.trip_update
    tu.trip.route_id = "1"              # no trip_id: key falls back to entity id
    tu.delay = -45
    s = tu.stop_time_update.add(stop_sequence=3, stop_id="64")
    s.arrival.delay = -30
    s.arrival.uncertainty = 0
    s = tu.stop_time_update.add(stop_id="1")
    s.departure.time = 1_700_000_500
    s.schedule_relationship = pb.TripUpdate.StopTimeUpdate.SKIPPED

    e = f.entity.add(id="tu-empty-trip")
    e.trip_update.trip.SetInParent()    # trip present, every field unset
    return f.SerializeToString()


CASES = {
    # file stem: (fixture, feed name, decoder, include_carriage_details)
    "vehicle_positions.v1": ("vehicle_positions.pb", "vehicle_positions", decode_vehicle_positions, False),
    "vehicle_positions.v2": ("vehicle_positions.pb", "vehicle_positions", decode_vehicle_positions, True),
    "trip_updates": ("trip_updates.pb", "trip_updates", decode_trip_updates, None),
    "edge_cases.vp": (EDGE, "vehicle_positions", decode_vehicle_positions, True),
    "edge_cases.tu": (EDGE, "trip_updates", decode_trip_updates, None),
}


def render(fixture: str, feed_name: str, decoder, carriage) -> str:
    feed = parse_feed(pathlib.Path(fixture).read_bytes() if isinstance(fixture, pathlib.Path)
                      else (FIXTURES / fixture).read_bytes())
    items = decoder(feed, include_carriage_details=carriage) if carriage is not None else decoder(feed)
    lines = []
    for item in items:
        rec = item["record"]
        envelope = {
            "schema_version": schema_version(bool(carriage) and feed_name == "vehicle_positions"),
            "feed": feed_name,
            "agency": AGENCY,
            "ingest_ts": INGEST_TS,
            "feed_timestamp": rec.get("feed_timestamp"),
            "raw_pb_b64": item["raw_pb_b64"],
            "payload": rec,
        }
        key = str(item["key"])
        assert "\t" not in key and "\n" not in key, key
        lines.append(key + "\t" + json.dumps(envelope, separators=(",", ":")))
    return "\n".join(lines) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="fail if committed files differ")
    args = ap.parse_args()

    OUT.mkdir(parents=True, exist_ok=True)
    stale = []
    edge = build_edge_feed()
    if args.check:
        if not EDGE.exists() or EDGE.read_bytes() != edge:
            stale.append(EDGE.name)
    else:
        EDGE.write_bytes(edge)
    for stem, case in CASES.items():
        text = render(*case)
        path = OUT / f"{stem}.golden"
        if args.check:
            if not path.exists() or path.read_text() != text:
                stale.append(path.name)
        else:
            path.write_text(text)
            print(f"wrote {path.relative_to(ROOT)}  {text.count(chr(10))} records")
    if stale:
        print("golden files out of date: " + ", ".join(stale), file=sys.stderr)
        print("run: python scripts/golden_envelopes.py", file=sys.stderr)
        return 1
    if args.check:
        print("golden files match the Python decoder")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
