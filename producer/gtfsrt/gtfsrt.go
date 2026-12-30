// Package gtfsrt decodes GTFS-realtime feeds into the JSON envelopes bronze
// ingests.
//
// It is a port of ingest/gtfs_rt.py and the envelope in the Python
// producer it replaced, and it is held to them byte for byte: the parity
// tests compare every Kafka key and value this package produces for the
// captured real MBTA feeds against scripts/golden_envelopes.py's output.
//
// Decoding happens in the producer so everything downstream of Kafka is
// self-describing. The original FeedEntity bytes travel along base64'd in
// raw_pb_b64, so bronze can be re-decoded after a decoder fix without
// re-fetching: the feed is a live window, not an archive.
package gtfsrt

import (
	"encoding/base64"
	"fmt"
	"strconv"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"

	"github.com/pranay-obla/transit-lakehouse/producer/pyjson"
)

// Envelope schema versions. v2 adds multi_carriage_details; the producer
// stamps whichever it actually emitted, so bronze can always tell which
// shape a row was written with.
const (
	SchemaV1 = 1
	SchemaV2 = 2
)

// SchemaVersion is the version stamped on an envelope.
func SchemaVersion(includeCarriageDetails bool) int {
	if includeCarriageDetails {
		return SchemaV2
	}
	return SchemaV1
}

// Enum value -> label. Labels rather than ints keep bronze readable and
// survive renumbering in future spec revisions.
var (
	scheduleRelationship = map[int32]string{
		0: "SCHEDULED", 1: "ADDED", 2: "UNSCHEDULED",
		3: "CANCELED", 5: "REPLACEMENT", 6: "DUPLICATED", 7: "DELETED",
	}
	stopScheduleRelationship = map[int32]string{
		0: "SCHEDULED", 1: "SKIPPED", 2: "NO_DATA", 3: "UNSCHEDULED",
	}
	vehicleStopStatus = map[int32]string{0: "INCOMING_AT", 1: "STOPPED_AT", 2: "IN_TRANSIT_TO"}
	occupancyStatus   = map[int32]string{
		0: "EMPTY", 1: "MANY_SEATS_AVAILABLE", 2: "FEW_SEATS_AVAILABLE",
		3: "STANDING_ROOM_ONLY", 4: "CRUSHED_STANDING_ROOM_ONLY",
		5: "FULL", 6: "NOT_ACCEPTING_PASSENGERS", 7: "NO_DATA_AVAILABLE",
		8: "NOT_BOARDABLE",
	}
)

// labelOr is Python's dict.get(v, str(v)).
func labelOr(m map[int32]string, v int32) string {
	if s, ok := m[v]; ok {
		return s
	}
	return strconv.Itoa(int(v))
}

// labelOrNil is Python's dict.get(v) on a field that is set, or None when
// it is not.
func labelOrNil[E ~int32](m map[int32]string, v *E) any {
	if v == nil {
		return nil
	}
	if s, ok := m[int32(*v)]; ok {
		return s
	}
	return nil
}

// Presence-preserving readers. proto2 marks a scalar's presence with a
// pointer, and the difference matters: a bus at bearing 0 is heading
// north, a bus with no bearing is a bus with no bearing.
func optStr(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}
func optU32(p *uint32) any {
	if p == nil {
		return nil
	}
	return *p
}
func optI32(p *int32) any {
	if p == nil {
		return nil
	}
	return *p
}
func optU64(p *uint64) any {
	if p == nil {
		return nil
	}
	return *p
}
func optI64(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}
func optF32(p *float32) any { // widened exactly as Python widens a float field
	if p == nil {
		return nil
	}
	return float64(*p)
}
func optF64(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}

// Item is one entity, decoded, keyed and ready to publish.
type Item struct {
	Key     string
	Record  pyjson.Object
	RawB64  string
	FeedTS  uint64
	EventTS *uint64 // nil when the entity carries no timestamp
}

// ParseFeed decodes a FeedMessage. Required proto2 fields are enforced, as
// the Python bindings enforce them.
func ParseFeed(raw []byte) (*gtfs.FeedMessage, error) {
	feed := &gtfs.FeedMessage{}
	if err := proto.Unmarshal(raw, feed); err != nil {
		return nil, fmt.Errorf("parse feed: %w", err)
	}
	return feed, nil
}

func rawB64(e *gtfs.FeedEntity) (string, error) {
	b, err := proto.Marshal(e)
	if err != nil {
		return "", fmt.Errorf("re-encode entity %q: %w", e.GetId(), err)
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

// tripDescriptor mirrors _trip_descriptor. Called on an absent trip it
// reads defaults, as Python does on an unset submessage: every optional
// field null, schedule_relationship its default label.
func tripDescriptor(t *gtfs.TripDescriptor) pyjson.Object {
	o := pyjson.Object{
		{"trip_id", nil}, {"route_id", nil}, {"direction_id", nil},
		{"start_time", nil}, {"start_date", nil},
		{"schedule_relationship", labelOr(scheduleRelationship, int32(t.GetScheduleRelationship()))},
	}
	if t != nil {
		o[0].V, o[1].V, o[2].V = optStr(t.TripId), optStr(t.RouteId), optU32(t.DirectionId)
		o[3].V, o[4].V = optStr(t.StartTime), optStr(t.StartDate)
	}
	return o
}

// keyOr is Python's `value or fallback` for a str-or-None value.
func keyOr(v any, fallback string) string {
	if s, ok := v.(string); ok && s != "" {
		return s
	}
	return fallback
}

// VehiclePositions yields one record per VehiclePosition entity.
// includeCarriageDetails is the schema-evolution switch: MBTA's
// multi_carriage_details, present on roughly 12% of vehicles.
func VehiclePositions(feed *gtfs.FeedMessage, includeCarriageDetails bool) ([]Item, error) {
	feedTS := feed.GetHeader().GetTimestamp()
	items := make([]Item, 0, len(feed.GetEntity()))
	for _, e := range feed.GetEntity() {
		v := e.GetVehicle()
		if v == nil {
			continue
		}
		var vehID, vehLabel any
		if v.Vehicle != nil {
			vehID, vehLabel = optStr(v.Vehicle.Id), optStr(v.Vehicle.Label)
		}
		var lat, lon, bearing, speed, odometer any
		if p := v.Position; p != nil {
			lat, lon = float64(p.GetLatitude()), float64(p.GetLongitude())
			bearing, speed, odometer = optF32(p.Bearing), optF32(p.Speed), optF64(p.Odometer)
		}
		var congestion any
		if v.CongestionLevel != nil {
			congestion = int32(*v.CongestionLevel)
		}

		rec := pyjson.Object{
			{"entity_id", e.GetId()},
			{"is_deleted", e.GetIsDeleted()},
			{"feed_timestamp", feedTS},
			{"vehicle_id", vehID},
			{"vehicle_label", vehLabel},
			{"event_timestamp", optU64(v.Timestamp)},
			{"latitude", lat},
			{"longitude", lon},
			{"bearing", bearing},
			{"speed", speed},
			{"odometer", odometer},
			{"current_stop_sequence", optU32(v.CurrentStopSequence)},
			{"stop_id", optStr(v.StopId)},
			{"current_status", labelOrNil(vehicleStopStatus, v.CurrentStatus)},
			{"congestion_level", congestion},
			{"occupancy_status", labelOrNil(occupancyStatus, v.OccupancyStatus)},
			{"occupancy_percentage", optU32(v.OccupancyPercentage)},
		}
		if v.Trip != nil {
			rec = append(rec, tripDescriptor(v.Trip)...)
		} else {
			rec = append(rec, pyjson.Object{
				{"trip_id", nil}, {"route_id", nil}, {"direction_id", nil},
				{"start_time", nil}, {"start_date", nil}, {"schedule_relationship", nil},
			}...)
		}

		if includeCarriageDetails {
			var carriages any // Python's `[...] or None`
			if cs := v.GetMultiCarriageDetails(); len(cs) > 0 {
				list := make([]pyjson.Object, 0, len(cs))
				for _, c := range cs {
					list = append(list, pyjson.Object{
						{"id", optStr(c.Id)},
						{"label", optStr(c.Label)},
						{"carriage_sequence", optU32(c.CarriageSequence)},
						{"occupancy_status", labelOrNil(occupancyStatus, c.OccupancyStatus)},
						{"occupancy_percentage", optI32(c.OccupancyPercentage)},
					})
				}
				carriages = list
			}
			rec = append(rec, pyjson.KV{K: "multi_carriage_details", V: carriages})
		}

		raw, err := rawB64(e)
		if err != nil {
			return nil, err
		}
		items = append(items, Item{
			Key: keyOr(vehID, e.GetId()), Record: rec, RawB64: raw,
			FeedTS: feedTS, EventTS: v.Timestamp,
		})
	}
	return items, nil
}

// TripUpdates yields one record per TripUpdate entity, stop_time_updates
// nested rather than exploded: a single poll carries tens of thousands of
// predictions and nearly all repeat the previous poll. Silver explodes
// them and keeps only the changes.
func TripUpdates(feed *gtfs.FeedMessage) ([]Item, error) {
	feedTS := feed.GetHeader().GetTimestamp()
	items := make([]Item, 0, len(feed.GetEntity()))
	for _, e := range feed.GetEntity() {
		tu := e.GetTripUpdate()
		if tu == nil {
			continue
		}
		stus := make([]Object, 0, len(tu.GetStopTimeUpdate()))
		for _, s := range tu.GetStopTimeUpdate() {
			var at, ad, au, dt, dd, du any
			if a := s.Arrival; a != nil {
				at, ad, au = optI64(a.Time), optI32(a.Delay), optI32(a.Uncertainty)
			}
			if d := s.Departure; d != nil {
				dt, dd, du = optI64(d.Time), optI32(d.Delay), optI32(d.Uncertainty)
			}
			stus = append(stus, Object{
				{"stop_sequence", optU32(s.StopSequence)},
				{"stop_id", optStr(s.StopId)},
				{"arrival_time", at},
				{"arrival_delay", ad},
				{"arrival_uncertainty", au},
				{"departure_time", dt},
				{"departure_delay", dd},
				{"departure_uncertainty", du},
				{"schedule_relationship", labelOr(stopScheduleRelationship, int32(s.GetScheduleRelationship()))},
			})
		}
		var vehID, vehLabel any
		if tu.Vehicle != nil {
			vehID, vehLabel = optStr(tu.Vehicle.Id), optStr(tu.Vehicle.Label)
		}
		trip := tripDescriptor(tu.Trip)
		rec := pyjson.Object{
			{"entity_id", e.GetId()},
			{"is_deleted", e.GetIsDeleted()},
			{"feed_timestamp", feedTS},
			{"event_timestamp", optU64(tu.Timestamp)},
			{"delay", optI32(tu.Delay)},
			{"vehicle_id", vehID},
			{"vehicle_label", vehLabel},
			{"stop_time_updates", stus},
		}
		rec = append(rec, trip...)

		raw, err := rawB64(e)
		if err != nil {
			return nil, err
		}
		items = append(items, Item{
			Key: keyOr(trip[0].V, e.GetId()), Record: rec, RawB64: raw,
			FeedTS: feedTS, EventTS: tu.Timestamp,
		})
	}
	return items, nil
}

// Object is shorthand inside this package.
type Object = pyjson.Object

// Envelope renders the Kafka value for one item.
func Envelope(it Item, schemaVersion int, feedName, agency string, ingestTS int64) []byte {
	return pyjson.Marshal(pyjson.Object{
		{"schema_version", schemaVersion},
		{"feed", feedName},
		{"agency", agency},
		{"ingest_ts", ingestTS}, // producer wall clock: what bronze partitions on
		{"feed_timestamp", it.FeedTS},
		{"raw_pb_b64", it.RawB64},
		{"payload", it.Record},
	})
}
