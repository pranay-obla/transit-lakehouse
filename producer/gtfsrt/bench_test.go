package gtfsrt

import (
	"os"
	"testing"
)

// BenchmarkDecodeAndEnvelope is the CPU half of a poll: parse the feed,
// decode every entity, re-encode its raw bytes and render its envelope.
// No network and no Kafka, so it measures the producer's own work, not
// MBTA's CDN or Redpanda. scripts/bench_python_decode.py does the same
// with the Python decoder on the same captured feeds.
func benchFeed(b *testing.B, path string, vp bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	records := 0
	for b.Loop() {
		feed, err := ParseFeed(raw)
		if err != nil {
			b.Fatal(err)
		}
		var items []Item
		if vp {
			items, err = VehiclePositions(feed, false)
		} else {
			items, err = TripUpdates(feed)
		}
		if err != nil {
			b.Fatal(err)
		}
		for _, it := range items {
			_ = Envelope(it, SchemaV1, "f", "MBTA", 1)
		}
		records = len(items)
	}
	b.ReportMetric(float64(records)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}

func BenchmarkVehiclePositions(b *testing.B) {
	benchFeed(b, "../../tests/fixtures/vehicle_positions.pb", true)
}

func BenchmarkTripUpdates(b *testing.B) {
	benchFeed(b, "../../tests/fixtures/trip_updates.pb", false)
}
