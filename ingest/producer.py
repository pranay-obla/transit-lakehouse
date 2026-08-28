"""GTFS-realtime -> Redpanda.

Polls the agency's VehiclePositions and TripUpdates feeds on independent
schedules, decodes the protobuf, and publishes one JSON envelope per
entity keyed by vehicle (or trip) so that all events for a vehicle land
on the same partition and stay ordered relative to each other.

Deliberately does NOT deduplicate. A 20s poll against a feed whose median
vehicle timestamp is ~9s old re-reports many vehicles unchanged; those
duplicates are real, and collapsing them here would hide the problem that
silver exists to solve. The duplicate rate is measured and logged instead.
"""
from __future__ import annotations

import json
import logging
import os
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterator, Optional

import requests
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from common.config import GTFS, KAFKA
from ingest.gtfs_rt import (
    decode_trip_updates,
    decode_vehicle_positions,
    parse_feed,
    schema_version,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-5s [%(name)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("producer")

_shutdown = threading.Event()

# Emit the MBTA multi-carriage extension? Off for the v1 schema. Flipping
# INCLUDE_CARRIAGE_DETAILS=true in .env is step 1 of the schema-evolution
# walkthrough (docs/schema-evolution.md) -- a config change, not a code
# change, because that is what it would be in production.
INCLUDE_CARRIAGE_DETAILS = os.getenv("INCLUDE_CARRIAGE_DETAILS", "false").lower() == "true"


# ── kafka ───────────────────────────────────────────────────────────────
def build_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA.bootstrap,
        "client.id": "gtfsrt-producer",
        # Idempotent + acks=all is the producer half of the exactly-once
        # story. It removes duplicates caused by broker-side retries; it
        # does nothing about duplicates in the feed itself.
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "zstd",
        "linger.ms": 50,
        "batch.size": 256 * 1024,
        "max.in.flight.requests.per.connection": 5,
        "retries": 10,
    })


def ensure_topics(bootstrap: str, topics: Dict[str, int]) -> None:
    """Create topics up front so partition count and retention are ours,
    not whatever auto-creation happens to default to."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=15).topics)
    wanted = [
        NewTopic(
            name, num_partitions=parts, replication_factor=1,
            config={
                # Bounded on purpose: the dev box has ~26 GB free.
                "retention.ms": str(24 * 60 * 60 * 1000),
                "retention.bytes": str(2 * 1024**3),
                "compression.type": "zstd",
            },
        )
        for name, parts in topics.items() if name not in existing
    ]
    if not wanted:
        log.info("topics already present: %s", ", ".join(topics))
        return
    for name, fut in admin.create_topics(wanted).items():
        try:
            fut.result()
            log.info("created topic %s", name)
        except Exception as exc:  # already-exists races are fine
            log.warning("create topic %s: %s", name, exc)


# ── polling ─────────────────────────────────────────────────────────────
@dataclass
class FeedPoller:
    """One feed, one thread, one cadence."""
    name: str
    url: str
    topic: str
    interval: int
    decoder: Callable[..., Iterator[dict]]
    producer: Producer
    etag: Optional[str] = None
    last_modified: Optional[str] = None
    stats: Dict[str, int] = field(default_factory=lambda: {
        "polls": 0, "not_modified": 0, "errors": 0,
        "entities": 0, "published": 0, "repeat_ts": 0,
    })
    # vehicle/trip -> last event_timestamp seen, for duplicate accounting
    _last_seen: Dict[str, int] = field(default_factory=dict)

    @retry(
        retry=retry_if_exception_type(requests.RequestException),
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=1, max=15),
        reraise=True,
    )
    def _fetch(self) -> Optional[bytes]:
        headers = {"User-Agent": "transit-lakehouse/1.0 (portfolio project)"}
        # Conditional GET: the CDN honours ETag, so an unchanged feed costs
        # one 304 instead of a megabyte.
        if self.etag:
            headers["If-None-Match"] = self.etag
        if self.last_modified:
            headers["If-Modified-Since"] = self.last_modified

        resp = requests.get(self.url, headers=headers, timeout=30)
        if resp.status_code == 304:
            return None
        resp.raise_for_status()
        self.etag = resp.headers.get("ETag", self.etag)
        self.last_modified = resp.headers.get("Last-Modified", self.last_modified)
        return resp.content

    def _delivery_report(self, err, _msg) -> None:
        if err is not None:
            self.stats["errors"] += 1
            log.error("[%s] delivery failed: %s", self.name, err)

    def poll_once(self) -> None:
        started = time.time()
        self.stats["polls"] += 1

        raw = self._fetch()
        if raw is None:
            self.stats["not_modified"] += 1
            log.debug("[%s] 304 not modified", self.name)
            return

        feed = parse_feed(raw)
        kwargs = (
            {"include_carriage_details": INCLUDE_CARRIAGE_DETAILS}
            if self.name == "vehicle_positions" else {}
        )

        ingest_ts = int(time.time() * 1000)
        count = repeats = 0
        for item in self.decoder(feed, **kwargs):
            rec = item["record"]
            count += 1

            key = item["key"]
            ev_ts = rec.get("event_timestamp")
            if ev_ts is not None and self._last_seen.get(key) == ev_ts:
                repeats += 1
            if ev_ts is not None:
                self._last_seen[key] = ev_ts

            envelope = {
                "schema_version": schema_version(
                    INCLUDE_CARRIAGE_DETAILS and self.name == "vehicle_positions"),
                "feed": self.name,
                "agency": GTFS.agency,
                # producer wall clock — what bronze partitions on
                "ingest_ts": ingest_ts,
                # the agency's own header timestamp for this snapshot
                "feed_timestamp": rec.get("feed_timestamp"),
                "raw_pb_b64": item["raw_pb_b64"],
                "payload": rec,
            }
            self.producer.produce(
                topic=self.topic,
                key=str(key).encode(),
                value=json.dumps(envelope, separators=(",", ":")).encode(),
                on_delivery=self._delivery_report,
            )
            self.producer.poll(0)

        self.producer.flush(20)
        self.stats["entities"] += count
        self.stats["published"] += count
        self.stats["repeat_ts"] += repeats

        elapsed = time.time() - started
        log.info(
            "[%s] %4d entities in %.2fs (%d bytes, %d repeated ts = %.0f%%)",
            self.name, count, elapsed, len(raw), repeats,
            100 * repeats / count if count else 0,
        )

    def run(self) -> None:
        log.info("[%s] polling %s every %ds -> %s",
                 self.name, self.url, self.interval, self.topic)
        while not _shutdown.is_set():
            cycle_start = time.time()
            try:
                self.poll_once()
            except Exception as exc:
                self.stats["errors"] += 1
                log.error("[%s] poll failed: %s", self.name, exc)
            # drift-free cadence: sleep the remainder, not a flat interval
            _shutdown.wait(max(0.0, self.interval - (time.time() - cycle_start)))
        log.info("[%s] stopped. stats=%s", self.name, self.stats)


def _handle_signal(signum, _frame) -> None:
    log.info("signal %s received, draining...", signum)
    _shutdown.set()


def main() -> int:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    ensure_topics(KAFKA.bootstrap, {KAFKA.topic_vp: 6, KAFKA.topic_tu: 6})
    producer = build_producer()

    pollers = [
        FeedPoller("vehicle_positions", GTFS.vp_url, KAFKA.topic_vp,
                   GTFS.poll_vp, decode_vehicle_positions, producer),
        FeedPoller("trip_updates", GTFS.tu_url, KAFKA.topic_tu,
                   GTFS.poll_tu, decode_trip_updates, producer),
    ]
    threads = [threading.Thread(target=p.run, name=p.name, daemon=True) for p in pollers]
    for t in threads:
        t.start()

    try:
        while any(t.is_alive() for t in threads):
            time.sleep(0.5)
    except KeyboardInterrupt:
        _shutdown.set()
    finally:
        _shutdown.set()
        for t in threads:
            t.join(timeout=30)
        producer.flush(30)
        total = sum(p.stats["published"] for p in pollers)
        log.info("drained. total published=%d", total)
    return 0


if __name__ == "__main__":
    sys.exit(main())
