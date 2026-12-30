package main

import (
	"hash/crc32"
	"math/rand/v2"

	"github.com/twmb/franz-go/pkg/kgo"
)

// librdkafkaPartitioner assigns partitions the way the Python producer's
// librdkafka did by default ("consistent_random"): CRC-32 (IEEE) of the
// key, modulo the partition count, and a random partition for an empty
// key.
//
// franz-go's default is murmur2, Java's partitioner. Using it would have
// sent every vehicle to a different partition than it had before the
// cutover, and for one retention window the same vehicle's events would
// sit on two partitions with no ordering between them. Matching the old
// hash keeps each vehicle where it was. TestPartitionsMatchLibrdkafka
// pins the hash; the live cutover check compared it against librdkafka
// itself.
type librdkafkaPartitioner struct{}

func (librdkafkaPartitioner) ForTopic(string) kgo.TopicPartitioner { return crcTopicPartitioner{} }

type crcTopicPartitioner struct{}

func (crcTopicPartitioner) RequiresConsistency(r *kgo.Record) bool { return len(r.Key) > 0 }

func (crcTopicPartitioner) Partition(r *kgo.Record, n int) int {
	if len(r.Key) == 0 {
		return rand.IntN(n)
	}
	return int(crc32.ChecksumIEEE(r.Key) % uint32(n))
}
