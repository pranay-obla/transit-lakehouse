"""Decoder tests against real captured protobuf bytes."""
from __future__ import annotations

import base64

from ingest.gtfs_rt import (
    decode_trip_updates,
    decode_vehicle_positions,
    parse_feed,
    schema_version,
)


def test_vehicle_positions_decode(vp_bytes):
    feed = parse_feed(vp_bytes)
    records = list(decode_vehicle_positions(feed))
    assert records, "fixture should contain vehicles"

    for item in records:
        rec = item["record"]
        assert item["key"], "every record needs a partition key"
        assert rec["feed_timestamp"] > 0
        if rec["latitude"] is not None:
            # Everything in the fixture is in the MBTA service area.
            assert 41.0 < rec["latitude"] < 43.5
            assert -72.0 < rec["longitude"] < -69.0


def test_raw_bytes_round_trip(vp_bytes):
    """raw_pb_b64 must decode back to the original entity.

    This is the guarantee that lets bronze be re-decoded in place after a
    decoder fix; if it does not hold, the raw column is dead weight.
    """
    feed = parse_feed(vp_bytes)
    entities = {e.id: e for e in feed.entity if e.HasField("vehicle")}
    for item in list(decode_vehicle_positions(feed))[:25]:
        original = entities[item["record"]["entity_id"]]
        assert base64.b64decode(item["raw_pb_b64"]) == original.SerializeToString()


def test_absent_scalar_is_none_not_zero(vp_bytes):
    """proto3 cannot distinguish absent from zero without HasField.

    A bus at bearing 0 is heading north; a bus with no bearing reported is
    a different fact, and conflating them silently invents data.
    """
    feed = parse_feed(vp_bytes)
    records = [i["record"] for i in decode_vehicle_positions(feed)]
    # At least some field in the fixture is genuinely absent.
    assert any(r["odometer"] is None for r in records)
    assert any(r["bearing"] is not None for r in records)


def test_enum_labels_not_raw_ints(vp_bytes):
    feed = parse_feed(vp_bytes)
    statuses = {i["record"]["current_status"] for i in decode_vehicle_positions(feed)}
    statuses.discard(None)
    assert statuses <= {"INCOMING_AT", "STOPPED_AT", "IN_TRANSIT_TO"}


def test_carriage_details_are_opt_in(vp_bytes):
    feed = parse_feed(vp_bytes)
    off = list(decode_vehicle_positions(feed, include_carriage_details=False))
    on = list(decode_vehicle_positions(feed, include_carriage_details=True))
    assert all("multi_carriage_details" not in i["record"] for i in off)
    assert all("multi_carriage_details" in i["record"] for i in on)


def test_schema_version_tracks_payload():
    assert schema_version(False) == 1
    assert schema_version(True) == 2


def test_trip_updates_nested_not_exploded(tu_bytes):
    feed = parse_feed(tu_bytes)
    records = list(decode_trip_updates(feed))
    assert records
    total_stus = sum(len(i["record"]["stop_time_updates"]) for i in records)
    # The whole reason bronze stores these nested.
    assert total_stus > len(records)
    for item in records[:20]:
        assert item["record"]["trip_id"] or item["record"]["entity_id"]


def test_stop_time_update_missing_times_survive(tu_bytes):
    """~5% of stop_time_updates carry neither arrival nor departure
    (SKIPPED stops). They must decode as nulls, not be dropped."""
    feed = parse_feed(tu_bytes)
    stus = [s for i in decode_trip_updates(feed) for s in i["record"]["stop_time_updates"]]
    assert any(s["arrival_time"] is None and s["departure_time"] is None for s in stus)
