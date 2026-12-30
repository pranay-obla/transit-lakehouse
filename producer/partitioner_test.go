package main

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

// testdata/librdkafka_partitions.tsv is not computed: it was recorded by
// producing every vehicle and trip key from the captured feeds through
// confluent-kafka (librdkafka, the Python producer's client, default
// partitioner) to a six-partition Redpanda topic and reading back where
// each record landed. The Go partitioner must agree on every key, or the
// cutover would move vehicles between partitions.
func TestPartitionsMatchLibrdkafka(t *testing.T) {
	f, err := os.Open("testdata/librdkafka_partitions.tsv")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tp := librdkafkaPartitioner{}.ForTopic("any")
	n := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		key, part, _ := strings.Cut(sc.Text(), "\t")
		want, _ := strconv.Atoi(part)
		if got := tp.Partition(&kgo.Record{Key: []byte(key)}, 6); got != want {
			t.Errorf("key %q: librdkafka chose partition %d, Go chose %d", key, want, got)
		}
		n++
	}
	if n < 900 {
		t.Fatalf("only %d keys checked", n)
	}
	t.Logf("%d keys, all on librdkafka's partition", n)
}
