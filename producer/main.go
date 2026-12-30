// Command producer polls GTFS-realtime feeds and publishes them to Kafka
// (Redpanda here).
//
// It replaced ingest/producer.py and keeps its contract exactly: the same
// topics, the same keys on the same partitions, and byte-identical JSON
// envelopes, which the parity tests check against the Python producer's
// output for captured real feeds. What changed is the runtime: one static
// binary instead of a Python interpreter, librdkafka and their
// dependencies.
//
// Each feed polls on its own cadence in its own goroutine and publishes one
// envelope per entity, keyed by vehicle (or trip) so a vehicle's events
// stay ordered on one partition. It deliberately does not deduplicate: a
// 20s poll against a feed whose median vehicle timestamp is ~9s old
// re-reports many vehicles unchanged, those repeats are real, and silver
// exists to remove them. The repeat rate is counted and logged instead.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/pranay-obla/transit-lakehouse/producer/gtfsrt"
)

// ── config ───────────────────────────────────────────────────────────────
// The same environment variables, with the same defaults, as
// common/config.py.

type config struct {
	bootstrap      []string
	topicVP        string
	topicTU        string
	agency         string
	vpURL          string
	tuURL          string
	pollVP         time.Duration
	pollTU         time.Duration
	carriageDetail bool
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

func envSeconds(key string, def int) (time.Duration, error) {
	s := env(key, strconv.Itoa(def))
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s=%q: want a positive number of seconds", key, s)
	}
	return time.Duration(n) * time.Second, nil
}

func loadConfig() (config, error) {
	c := config{
		bootstrap: strings.Split(env("KAFKA_BOOTSTRAP", "localhost:19092"), ","),
		topicVP:   env("TOPIC_VEHICLE_POSITIONS", "gtfsrt.vehicle_positions"),
		topicTU:   env("TOPIC_TRIP_UPDATES", "gtfsrt.trip_updates"),
		agency:    env("GTFS_AGENCY", "MBTA"),
		vpURL:     env("GTFS_RT_VEHICLE_POSITIONS_URL", ""),
		tuURL:     env("GTFS_RT_TRIP_UPDATES_URL", ""),
		// A config switch, not a code change, because that is what turning
		// on a new field would be in production: step 1 of
		// docs/schema-evolution.md.
		carriageDetail: strings.ToLower(env("INCLUDE_CARRIAGE_DETAILS", "false")) == "true",
	}
	var err error
	if c.pollVP, err = envSeconds("POLL_INTERVAL_VP", 20); err != nil {
		return c, err
	}
	if c.pollTU, err = envSeconds("POLL_INTERVAL_TU", 60); err != nil {
		return c, err
	}
	if c.vpURL == "" || c.tuURL == "" {
		return c, errors.New("GTFS_RT_VEHICLE_POSITIONS_URL and GTFS_RT_TRIP_UPDATES_URL must be set (see .env.example)")
	}
	return c, nil
}

// ── logging ──────────────────────────────────────────────────────────────
// The Python producer's format: "15:04:05 INFO  [producer] message".

func logf(level, format string, args ...any) {
	fmt.Fprintf(os.Stderr, "%s %-5s [producer] %s\n",
		time.Now().Format("15:04:05"), level, fmt.Sprintf(format, args...))
}

// ── kafka ────────────────────────────────────────────────────────────────

func newClient(c config) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(c.bootstrap...),
		kgo.ClientID("gtfsrt-producer"),
		// Idempotent writes (franz-go's default) with acks=all are the
		// producer half of exactly-once: they remove duplicates caused by
		// broker-side retries. They do nothing about repeats in the feed.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
		kgo.ProducerLinger(50*time.Millisecond),
		kgo.ProducerBatchMaxBytes(256*1024),
		// No in-flight setting: with idempotence franz-go already allows 5
		// per broker (Kafka v1+), the Python producer's max.in.flight=5.
		kgo.RecordRetries(10),
		kgo.RecordPartitioner(librdkafkaPartitioner{}),
	)
}

// ensureTopics creates the topics up front so partition count and
// retention are ours, not whatever auto-creation defaults to.
func ensureTopics(ctx context.Context, cl *kgo.Client, topics []string) error {
	adm := kadm.NewClient(cl)
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	existing, err := adm.ListTopics(ctx, topics...)
	if err != nil {
		return fmt.Errorf("list topics: %w", err)
	}
	var missing []string
	for _, t := range topics {
		if !existing.Has(t) {
			missing = append(missing, t)
		}
	}
	if len(missing) == 0 {
		logf("INFO", "topics already present: %s", strings.Join(topics, ", "))
		return nil
	}
	s := func(v string) *string { return &v }
	cfg := map[string]*string{
		// Bounded on purpose: the dev box has little disk to spare.
		"retention.ms":     s(strconv.Itoa(24 * 60 * 60 * 1000)),
		"retention.bytes":  s(strconv.FormatInt(2<<30, 10)),
		"compression.type": s("zstd"),
	}
	resp, err := adm.CreateTopics(ctx, 6, 1, cfg, missing...)
	if err != nil {
		return fmt.Errorf("create topics: %w", err)
	}
	for _, r := range resp {
		switch {
		case r.Err == nil:
			logf("INFO", "created topic %s", r.Topic)
		case errors.Is(r.Err, kerr.TopicAlreadyExists): // a race with another creator is fine
		default:
			logf("WARN", "create topic %s: %v", r.Topic, r.Err)
		}
	}
	return nil
}

// ── polling ──────────────────────────────────────────────────────────────

type stats struct {
	polls, notModified, errors, entities, published, repeatTS atomic.Int64
}

func (s *stats) String() string {
	return fmt.Sprintf("{polls:%d not_modified:%d errors:%d entities:%d published:%d repeat_ts:%d}",
		s.polls.Load(), s.notModified.Load(), s.errors.Load(), s.entities.Load(),
		s.published.Load(), s.repeatTS.Load())
}

// poller is one feed, one goroutine, one cadence.
type poller struct {
	name     string
	url      string
	topic    string
	interval time.Duration
	agency   string
	carriage bool // only ever true for vehicle_positions
	client   *kgo.Client
	http     *http.Client

	etag, lastModified string
	lastSeen           map[string]uint64 // key -> last event timestamp, for repeat accounting
	stats              stats
}

const userAgent = "transit-lakehouse/1.0 (portfolio project)"

// fetch does a conditional GET with the Python producer's retry policy:
// four attempts, waiting 1s, 2s and 4s (exponential, capped at 15s),
// retrying network errors and any 4xx/5xx. A nil body means 304.
func (p *poller) fetch(ctx context.Context) ([]byte, error) {
	var lastErr error
	for attempt := 1; attempt <= 4; attempt++ {
		if attempt > 1 {
			wait := min(time.Duration(1<<(attempt-2))*time.Second, 15*time.Second)
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		body, retryable, err := p.fetchOnce(ctx)
		if err == nil {
			return body, nil
		}
		lastErr = err
		if !retryable {
			break
		}
	}
	return nil, lastErr
}

func (p *poller) fetchOnce(ctx context.Context) (body []byte, retryable bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url, nil)
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("User-Agent", userAgent)
	// The CDN honours ETag, so an unchanged feed costs one 304 instead of
	// a megabyte.
	if p.etag != "" {
		req.Header.Set("If-None-Match", p.etag)
	}
	if p.lastModified != "" {
		req.Header.Set("If-Modified-Since", p.lastModified)
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return nil, true, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified {
		return nil, false, nil
	}
	if resp.StatusCode >= 400 {
		io.Copy(io.Discard, resp.Body)
		return nil, true, fmt.Errorf("GET %s: %s", p.url, resp.Status)
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, true, err
	}
	if v := resp.Header.Get("ETag"); v != "" {
		p.etag = v
	}
	if v := resp.Header.Get("Last-Modified"); v != "" {
		p.lastModified = v
	}
	return b, false, nil
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func (p *poller) pollOnce(ctx context.Context) error {
	started := time.Now()
	p.stats.polls.Add(1)

	raw, err := p.fetch(ctx)
	if err != nil {
		return err
	}
	fetched := time.Now()
	if raw == nil {
		p.stats.notModified.Add(1)
		return nil
	}

	feed, err := gtfsrt.ParseFeed(raw)
	if err != nil {
		return err
	}
	var items []gtfsrt.Item
	if p.name == "vehicle_positions" {
		items, err = gtfsrt.VehiclePositions(feed, p.carriage)
	} else {
		items, err = gtfsrt.TripUpdates(feed)
	}
	if err != nil {
		return err
	}

	decoded := time.Now()
	ingestTS := decoded.UnixMilli()
	schema := gtfsrt.SchemaVersion(p.carriage)
	repeats := 0
	for _, it := range items {
		if it.EventTS != nil {
			if last, ok := p.lastSeen[it.Key]; ok && last == *it.EventTS {
				repeats++
			}
			p.lastSeen[it.Key] = *it.EventTS
		}
		rec := &kgo.Record{
			Topic: p.topic,
			Key:   []byte(it.Key),
			Value: gtfsrt.Envelope(it, schema, p.name, p.agency, ingestTS),
		}
		p.client.Produce(ctx, rec, func(_ *kgo.Record, err error) {
			if err != nil {
				p.stats.errors.Add(1)
				logf("ERROR", "[%s] delivery failed: %v", p.name, err)
			}
		})
	}

	flushCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := p.client.Flush(flushCtx); err != nil {
		logf("WARN", "[%s] flush: %v", p.name, err)
	}

	n := len(items)
	p.stats.entities.Add(int64(n))
	p.stats.published.Add(int64(n))
	p.stats.repeatTS.Add(int64(repeats))
	pct := 0.0
	if n > 0 {
		pct = 100 * float64(repeats) / float64(n)
	}
	// The Python producer's line, plus where the time went: the CDN, our
	// own decoding, or Kafka acknowledging the batch.
	logf("INFO", "[%s] %4d entities in %.2fs (%d bytes, %d repeated ts = %.0f%%) fetch %.0fms decode %.0fms publish %.0fms",
		p.name, n, time.Since(started).Seconds(), len(raw), repeats, pct,
		ms(fetched.Sub(started)), ms(decoded.Sub(fetched)), ms(time.Since(decoded)))
	return nil
}

// run polls until shutdown. A poll in progress is allowed to finish, so
// the records it fetched are published rather than dropped mid-batch; the
// cadence is drift-free (sleep the remainder, not a flat interval).
func (p *poller) run(shutdown <-chan struct{}) {
	logf("INFO", "[%s] polling %s every %ds -> %s", p.name, p.url, int(p.interval.Seconds()), p.topic)
	for {
		cycle := time.Now()
		if err := p.pollOnce(context.Background()); err != nil {
			p.stats.errors.Add(1)
			logf("ERROR", "[%s] poll failed: %v", p.name, err)
		}
		select {
		case <-shutdown:
			logf("INFO", "[%s] stopped. stats=%s", p.name, &p.stats)
			return
		case <-time.After(max(0, p.interval-time.Since(cycle))):
		}
	}
}

func main() {
	os.Exit(realMain())
}

func realMain() int {
	cfg, err := loadConfig()
	if err != nil {
		logf("ERROR", "%v", err)
		return 2
	}
	client, err := newClient(cfg)
	if err != nil {
		logf("ERROR", "kafka client: %v", err)
		return 1
	}
	defer client.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := ensureTopics(ctx, client, []string{cfg.topicVP, cfg.topicTU}); err != nil {
		logf("ERROR", "%v", err)
		return 1
	}

	httpClient := &http.Client{Timeout: 30 * time.Second}
	pollers := []*poller{
		{name: "vehicle_positions", url: cfg.vpURL, topic: cfg.topicVP, interval: cfg.pollVP,
			carriage: cfg.carriageDetail},
		{name: "trip_updates", url: cfg.tuURL, topic: cfg.topicTU, interval: cfg.pollTU},
	}
	var wg sync.WaitGroup
	for _, p := range pollers {
		p.agency, p.client, p.http, p.lastSeen = cfg.agency, client, httpClient, map[string]uint64{}
		wg.Add(1)
		go func() { defer wg.Done(); p.run(ctx.Done()) }()
	}

	<-ctx.Done()
	logf("INFO", "signal received, draining...")
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		logf("WARN", "pollers did not stop within 30s")
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.Flush(flushCtx); err != nil {
		logf("WARN", "final flush: %v", err)
	}
	var total int64
	for _, p := range pollers {
		total += p.stats.published.Load()
	}
	logf("INFO", "drained. total published=%d", total)
	return 0
}
