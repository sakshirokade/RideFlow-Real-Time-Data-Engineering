"""
RideFlow output viewer
======================

Reads the two streams and shows, every few seconds, what is really arriving:

  events/s per topic, % late events, % duplicates, out-of-order pings,
  requests from the surge venue zone, and a few sample events.

Run it:
  python output.py                         # read from Kafka on localhost:9092
  python output.py --samples 3 --every 10  # show 3 sample events every 10 s
  python simulator.py --sink print --rate 200 | python output.py --stdin   # no Kafka needed
"""

import argparse
import json
import sys
import time
from datetime import datetime

import h3

DRIVER_TOPIC = "driver_location"
REQUEST_TOPIC = "ride_request"
VENUES = {
    "msg": ("Madison Square Garden", 40.7505, -73.9934),
    "yankee": ("Yankee Stadium", 40.8296, -73.9262),
    "barclays": ("Barclays Center", 40.6826, -73.9754),
}


def seconds_since_epoch(iso):
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


class Counter:
    """Counts what arrives. A late event is one whose timestamp is more than 3 s old."""

    def __init__(self, venue="msg", late_after_s=3.0):
        name, lat, lon = VENUES[venue]
        self.venue_name = name
        self.venue_zones = set(h3.grid_disk(h3.latlng_to_cell(lat, lon, 8), 1))
        self.late_after_s = late_after_s
        self.seen_ids = set()
        self.last_time = {}   # driver_id / request_id -> newest timestamp seen
        self.window = self.empty()
        self.total = self.empty()

    @staticmethod
    def empty():
        return {"events": 0, DRIVER_TOPIC: 0, REQUEST_TOPIC: 0, "late": 0, "dup": 0,
                "out_of_order": 0, "venue_requests": 0}

    def add(self, topic, event, arrived_at):
        w = self.window
        w["events"] += 1
        w[topic] += 1

        t = seconds_since_epoch(event["timestamp"])
        if arrived_at - t > self.late_after_s:
            w["late"] += 1

        if event["event_id"] in self.seen_ids:
            w["dup"] += 1
        self.seen_ids.add(event["event_id"])
        if len(self.seen_ids) > 2_000_000:   # keep memory in check on long runs
            self.seen_ids.clear()

        key = event.get("driver_id") or event.get("request_id")
        if key in self.last_time and t < self.last_time[key]:
            w["out_of_order"] += 1
        else:
            self.last_time[key] = t

        if topic == REQUEST_TOPIC:
            if h3.latlng_to_cell(event["pickup_lat"], event["pickup_lon"], 8) in self.venue_zones:
                w["venue_requests"] += 1

    def report(self, seconds):
        w = self.window
        n = max(w["events"], 1)
        line = (f"{w['events'] / seconds:6.0f} events/s | "
                f"driver_location {w[DRIVER_TOPIC] / seconds:5.0f}/s | "
                f"ride_request {w[REQUEST_TOPIC] / seconds:4.0f}/s | "
                f"late {w['late'] / n:5.1%} | duplicates {w['dup'] / n:5.1%} | "
                f"out of order {w['out_of_order']:5d} | "
                f"requests at {self.venue_name} {w['venue_requests']:5d}")
        for k in self.total:
            self.total[k] += w[k]
        self.window = self.empty()
        return line


def read_kafka(bootstrap, from_start):
    from confluent_kafka import Consumer
    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"rideflow-output-{int(time.time())}",
        "auto.offset.reset": "earliest" if from_start else "latest",
    })
    c.subscribe([DRIVER_TOPIC, REQUEST_TOPIC])
    try:
        while True:
            msgs = c.consume(num_messages=2000, timeout=0.5)
            if not msgs:
                yield None, None          # nothing right now; lets the loop print stats
            for m in msgs:
                if not m.error():
                    yield m.topic(), m.value().decode()
    finally:
        c.close()


def read_stdin():
    for line in sys.stdin:
        topic, _, value = line.rstrip("\n").partition("\t")
        if value:
            yield topic, value


def main():
    p = argparse.ArgumentParser(description="Show what the RideFlow simulator is sending")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--stdin", action="store_true", help="read 'topic<TAB>json' lines from the simulator")
    p.add_argument("--from-start", action="store_true", help="read the topics from the beginning")
    p.add_argument("--every", type=float, default=5.0, help="seconds between report lines")
    p.add_argument("--samples", type=int, default=1, help="sample events to print per report")
    p.add_argument("--venue", choices=list(VENUES), default="msg")
    p.add_argument("--duration", type=float, help="stop after this many seconds")
    a = p.parse_args()

    source = read_stdin() if a.stdin else read_kafka(a.bootstrap, a.from_start)
    counter = Counter(a.venue)
    start = last = time.time()
    samples = 0
    print(f"reading {'stdin' if a.stdin else a.bootstrap} ... (Ctrl+C to stop)")
    try:
        for topic, value in source:
            now = time.time()
            if value is not None:
                event = json.loads(value)
                counter.add(topic, event, now)
                if samples < a.samples:
                    print(f"  sample {topic}: {value}")
                    samples += 1
            if now - last >= a.every:
                print(counter.report(now - last), flush=True)
                last, samples = now, 0
            if a.duration and now - start >= a.duration:
                break
    except KeyboardInterrupt:
        pass
    if counter.window["events"]:
        print(counter.report(max(time.time() - last, 1e-9)))
    t = counter.total
    secs = time.time() - start
    print(f"\nTOTAL {t['events']} events in {secs:.0f} s = {t['events'] / secs:.0f} events/s | "
          f"late {t['late'] / max(t['events'], 1):.1%} | duplicates {t['dup'] / max(t['events'], 1):.1%}")


if __name__ == "__main__":
    main()
