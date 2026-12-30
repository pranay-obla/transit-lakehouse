"""GTFS-realtime protobuf decoding -- the reference implementation.

The producer that runs is Go (producer/gtfsrt), a port of this module.
This one stays as its specification: scripts/golden_envelopes.py runs it
over the captured feeds to write the bytes the Go producer must reproduce,
and CI regenerates those files to prove the two still agree.

Decoding happens in the producer, not in Spark, so that everything downstream of
Kafka is self-describing. The original `FeedEntity` bytes are carried
along base64-encoded in `raw_pb_b64`, which means bronze can be
re-decoded in place after a decoder fix without re-fetching from the
agency — the feed is a live window, not an archive, so a byte we drop
now is a byte we cannot get back.
"""
from __future__ import annotations

import base64
from typing import Any, Dict, Iterator, List, Optional

from google.transit import gtfs_realtime_pb2 as pb

# Wire schema version of the JSON envelope. v2 adds multi_carriage_details.
# The producer stamps whichever version matches what it actually emitted,
# so bronze can always tell which shape a row was written with -- without
# that, "why is this column null?" is unanswerable after the fact.
SCHEMA_VERSION_V1 = 1
SCHEMA_VERSION_V2 = 2


def schema_version(include_carriage_details: bool) -> int:
    return SCHEMA_VERSION_V2 if include_carriage_details else SCHEMA_VERSION_V1

# GTFS-RT enum -> label. Storing labels rather than ints keeps bronze
# readable and survives enum renumbering in future spec revisions.
_SCHEDULE_RELATIONSHIP = {
    0: "SCHEDULED", 1: "ADDED", 2: "UNSCHEDULED",
    3: "CANCELED", 5: "REPLACEMENT", 6: "DUPLICATED", 7: "DELETED",
}
_STOP_SCHEDULE_RELATIONSHIP = {
    0: "SCHEDULED", 1: "SKIPPED", 2: "NO_DATA", 3: "UNSCHEDULED",
}
_VEHICLE_STOP_STATUS = {0: "INCOMING_AT", 1: "STOPPED_AT", 2: "IN_TRANSIT_TO"}
_OCCUPANCY_STATUS = {
    0: "EMPTY", 1: "MANY_SEATS_AVAILABLE", 2: "FEW_SEATS_AVAILABLE",
    3: "STANDING_ROOM_ONLY", 4: "CRUSHED_STANDING_ROOM_ONLY",
    5: "FULL", 6: "NOT_ACCEPTING_PASSENGERS", 7: "NO_DATA_AVAILABLE",
    8: "NOT_BOARDABLE",
}


def parse_feed(raw: bytes) -> pb.FeedMessage:
    feed = pb.FeedMessage()
    feed.ParseFromString(raw)
    return feed


def _opt(msg, field: str) -> Optional[Any]:
    """Return a field only if it was actually set on the wire.

    proto3 cannot distinguish 'absent' from 'zero' for scalars without
    HasField, and the difference matters: a bus at bearing 0 is heading
    north, a bus with no bearing is a bus with no bearing.
    """
    return getattr(msg, field) if msg.HasField(field) else None


def _trip_descriptor(trip) -> Dict[str, Any]:
    return {
        "trip_id": _opt(trip, "trip_id"),
        "route_id": _opt(trip, "route_id"),
        "direction_id": _opt(trip, "direction_id"),
        "start_time": _opt(trip, "start_time"),
        "start_date": _opt(trip, "start_date"),
        "schedule_relationship": _SCHEDULE_RELATIONSHIP.get(
            trip.schedule_relationship, str(trip.schedule_relationship)
        ),
    }


def decode_vehicle_positions(
    feed: pb.FeedMessage,
    include_carriage_details: bool = False,
) -> Iterator[Dict[str, Any]]:
    """Yield one record per VehiclePosition entity.

    `include_carriage_details` is off by default: it is the field used to
    demonstrate Iceberg schema evolution against a real feed extension
    rather than a synthetic one (MBTA populates it for ~12% of vehicles).
    """
    feed_ts = feed.header.timestamp
    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue
        v = entity.vehicle
        pos = v.position if v.HasField("position") else None

        rec: Dict[str, Any] = {
            "entity_id": entity.id,
            "is_deleted": entity.is_deleted,
            "feed_timestamp": feed_ts,
            "vehicle_id": _opt(v.vehicle, "id") if v.HasField("vehicle") else None,
            "vehicle_label": _opt(v.vehicle, "label") if v.HasField("vehicle") else None,
            "event_timestamp": _opt(v, "timestamp"),
            "latitude": pos.latitude if pos is not None else None,
            "longitude": pos.longitude if pos is not None else None,
            "bearing": _opt(pos, "bearing") if pos is not None else None,
            "speed": _opt(pos, "speed") if pos is not None else None,
            "odometer": _opt(pos, "odometer") if pos is not None else None,
            "current_stop_sequence": _opt(v, "current_stop_sequence"),
            "stop_id": _opt(v, "stop_id"),
            "current_status": _VEHICLE_STOP_STATUS.get(v.current_status)
            if v.HasField("current_status") else None,
            "congestion_level": v.congestion_level if v.HasField("congestion_level") else None,
            "occupancy_status": _OCCUPANCY_STATUS.get(v.occupancy_status)
            if v.HasField("occupancy_status") else None,
            "occupancy_percentage": _opt(v, "occupancy_percentage"),
            **(_trip_descriptor(v.trip) if v.HasField("trip") else {
                "trip_id": None, "route_id": None, "direction_id": None,
                "start_time": None, "start_date": None, "schedule_relationship": None,
            }),
        }

        if include_carriage_details:
            rec["multi_carriage_details"] = [
                {
                    "id": _opt(c, "id"),
                    "label": _opt(c, "label"),
                    "carriage_sequence": _opt(c, "carriage_sequence"),
                    "occupancy_status": _OCCUPANCY_STATUS.get(c.occupancy_status)
                    if c.HasField("occupancy_status") else None,
                    "occupancy_percentage": _opt(c, "occupancy_percentage"),
                }
                for c in v.multi_carriage_details
            ] or None

        yield {
            "record": rec,
            "key": rec["vehicle_id"] or entity.id,
            "raw_pb_b64": base64.b64encode(entity.SerializeToString()).decode("ascii"),
        }


def decode_trip_updates(feed: pb.FeedMessage) -> Iterator[Dict[str, Any]]:
    """Yield one record per TripUpdate entity, stop_time_updates nested.

    Nested rather than exploded on purpose: a single poll carries ~36k
    stop_time_updates, and the overwhelming majority are byte-identical
    to the previous poll. Exploding at ingest would write ~155M rows/day
    of almost entirely redundant predictions. Silver explodes it and
    keeps only changed predictions.
    """
    feed_ts = feed.header.timestamp
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        tu = entity.trip_update

        stop_time_updates: List[Dict[str, Any]] = []
        for stu in tu.stop_time_update:
            arr = stu.arrival if stu.HasField("arrival") else None
            dep = stu.departure if stu.HasField("departure") else None
            stop_time_updates.append({
                "stop_sequence": _opt(stu, "stop_sequence"),
                "stop_id": _opt(stu, "stop_id"),
                "arrival_time": _opt(arr, "time") if arr is not None else None,
                "arrival_delay": _opt(arr, "delay") if arr is not None else None,
                "arrival_uncertainty": _opt(arr, "uncertainty") if arr is not None else None,
                "departure_time": _opt(dep, "time") if dep is not None else None,
                "departure_delay": _opt(dep, "delay") if dep is not None else None,
                "departure_uncertainty": _opt(dep, "uncertainty") if dep is not None else None,
                "schedule_relationship": _STOP_SCHEDULE_RELATIONSHIP.get(
                    stu.schedule_relationship, str(stu.schedule_relationship)
                ),
            })

        rec = {
            "entity_id": entity.id,
            "is_deleted": entity.is_deleted,
            "feed_timestamp": feed_ts,
            "event_timestamp": _opt(tu, "timestamp"),
            "delay": _opt(tu, "delay"),
            "vehicle_id": _opt(tu.vehicle, "id") if tu.HasField("vehicle") else None,
            "vehicle_label": _opt(tu.vehicle, "label") if tu.HasField("vehicle") else None,
            "stop_time_updates": stop_time_updates,
            **_trip_descriptor(tu.trip),
        }

        yield {
            "record": rec,
            "key": rec["trip_id"] or entity.id,
            "raw_pb_b64": base64.b64encode(entity.SerializeToString()).decode("ascii"),
        }
