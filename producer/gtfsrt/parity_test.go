package gtfsrt

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// The reference these tests hold the Go producer to: every Kafka key and
// value the Python producer emitted for the same input, written by
// scripts/golden_envelopes.py with the wall clock pinned.
const (
	goldenIngestTS = 1_700_000_000_000
	goldenAgency   = "MBTA"
)

type parityCase struct {
	golden   string
	fixture  string
	feed     string
	carriage bool
}

var parityCases = []parityCase{
	// captured real MBTA feeds
	{"vehicle_positions.v1", "../../tests/fixtures/vehicle_positions.pb", "vehicle_positions", false},
	{"vehicle_positions.v2", "../../tests/fixtures/vehicle_positions.pb", "vehicle_positions", true},
	{"trip_updates", "../../tests/fixtures/trip_updates.pb", "trip_updates", false},
	// synthetic: the paths the real captures never reach
	{"edge_cases.vp", "../testdata/edge_cases.pb", "vehicle_positions", true},
	{"edge_cases.tu", "../testdata/edge_cases.pb", "trip_updates", false},
}

func readGolden(t *testing.T, stem string) (keys []string, values [][]byte) {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "testdata", stem+".golden"))
	if err != nil {
		t.Fatalf("golden %s: %v (run scripts/golden_envelopes.py)", stem, err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 16<<20)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), "\t")
		if !ok {
			t.Fatalf("golden %s: malformed line", stem)
		}
		keys, values = append(keys, k), append(values, []byte(v))
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return keys, values
}

func decode(t *testing.T, c parityCase) []Item {
	t.Helper()
	raw, err := os.ReadFile(c.fixture)
	if err != nil {
		t.Fatal(err)
	}
	feed, err := ParseFeed(raw)
	if err != nil {
		t.Fatal(err)
	}
	var items []Item
	if c.feed == "vehicle_positions" {
		items, err = VehiclePositions(feed, c.carriage)
	} else {
		items, err = TripUpdates(feed)
	}
	if err != nil {
		t.Fatal(err)
	}
	return items
}

// firstDiff shows where two renderings part ways, with some context.
func firstDiff(want, got []byte) string {
	i := 0
	for i < len(want) && i < len(got) && want[i] == got[i] {
		i++
	}
	lo := max(0, i-60)
	return "at byte " + strconv.Itoa(i) + "\n  want …" + string(want[lo:min(len(want), i+60)]) +
		"\n  got  …" + string(got[lo:min(len(got), i+60)])
}

func TestParityWithPythonProducer(t *testing.T) {
	for _, c := range parityCases {
		t.Run(c.golden, func(t *testing.T) {
			wantKeys, wantVals := readGolden(t, c.golden)
			items := decode(t, c)
			if len(items) != len(wantVals) {
				t.Fatalf("record count: want %d, got %d", len(wantVals), len(items))
			}
			for i, it := range items {
				if it.Key != wantKeys[i] {
					t.Fatalf("record %d key: want %q, got %q", i, wantKeys[i], it.Key)
				}
				got := Envelope(it, SchemaVersion(c.carriage && c.feed == "vehicle_positions"),
					c.feed, goldenAgency, goldenIngestTS)
				if !bytes.Equal(got, wantVals[i]) {
					t.Fatalf("record %d (%s) value differs %s", i, it.Key, firstDiff(wantVals[i], got))
				}
			}
		})
	}
}
