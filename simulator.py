"""
RideFlow event simulator - New York City
========================================

Sends two live streams into Kafka:

  driver_location : driver_id, lat, lon, speed_kmph, status, timestamp
                    every driver sends one ping every 3 seconds
  ride_request    : request_id, rider_id, pickup/drop lat/lon, vehicle_type, timestamp

Where and how fast things happen is learned from real NYC TLC taxi trips
(nyc_profile.json, made by prepare_data.py): busy zones get more drivers and
requests, trips go where real trips go, and drivers drive at the real median
taxi speed for each hour of the day.

To make the data look like the real world (and to test the pipeline), it also adds:

  * GPS noise          - every position is a few metres off, a few are 150-400 m off
  * late events        - some events arrive 5-60 s after they happened (out of order)
  * duplicate events   - some events are sent twice (same event_id)
  * surge mode         - a game ends at Madison Square Garden and that H3 zone
                         floods with ride requests; nearby idle drivers head there

Run it:
  python simulator.py                          # 5,000 events/s into Kafka on localhost:9092
  python simulator.py --rate 2000 --duration 60
  python simulator.py --surge-at 60            # surge starts after 1 minute
  python simulator.py --sink print --rate 20   # no Kafka needed, prints events

During a run you can switch surge on/off by creating/deleting a file named SURGE_ON
in the folder you started the simulator from.
"""

import argparse
import csv
import heapq
import itertools
import json
import math
import os
import random
import time
import uuid
from datetime import datetime, timezone

import h3
from faker import Faker

DRIVER_TOPIC = "driver_location"
REQUEST_TOPIC = "ride_request"
H3_RES = 8  # zone size used everywhere in RideFlow

# ---------------------------------------------------------------------------
# New York City map data, learned from real TLC taxi trips
# ---------------------------------------------------------------------------
# nyc_zones.csv     : centre point and size of the 263 official TLC taxi zones
# nyc_profile.json  : made by prepare_data.py from a month of real yellow-taxi trips:
#                     how busy each zone is, where its trips go, and speed per hour

HERE = os.path.dirname(os.path.abspath(__file__))


def load_city():
    with open(os.path.join(HERE, "nyc_zones.csv")) as f:
        zones = {r["zone_id"]: r for r in csv.DictReader(f)}
    with open(os.path.join(HERE, "nyc_profile.json")) as f:
        profile = json.load(f)

    # Busy places per borough: (zone name, lat, lon, pickups per month, zone radius km).
    # Drivers stay in their borough so they do not drive straight across a river.
    hotspots = {}
    for zone_id, pickups in profile["pickups_by_zone"].items():
        z = zones[zone_id]
        borough = z["borough"].lower().replace(" ", "_")
        if borough in ("manhattan", "brooklyn", "queens", "bronx"):
            hotspots.setdefault(borough, []).append(
                (z["zone"], float(z["lat"]), float(z["lon"]), pickups, float(z["radius_km"])))

    # Ride requests: pickup zones weighted by real pickups, drop zones by real trips.
    pickup_zones = [(zones[k], v) for k, v in profile["pickups_by_zone"].items()
                    if zones[k]["borough"] not in ("EWR", "Unknown", "N/A")]
    destinations = {k: [(zones[d], n) for d, n in v.items()
                        if zones[d]["borough"] not in ("EWR", "Unknown", "N/A")]
                    for k, v in profile["destinations_by_zone"].items()}
    return hotspots, pickup_zones, destinations, profile["median_speed_kmph_by_hour"]


HOTSPOTS, PICKUP_ZONES, DESTINATIONS, SPEED_BY_HOUR = load_city()
BOROUGH_WEIGHTS = {b: sum(h[3] for h in spots) for b, spots in HOTSPOTS.items()}

# Where a big game can end (demo story). Default: Madison Square Garden.
VENUES = {
    "msg": ("Madison Square Garden", 40.7505, -73.9934, "manhattan"),
    "yankee": ("Yankee Stadium", 40.8296, -73.9262, "bronx"),
    "barclays": ("Barclays Center", 40.6826, -73.9754, "brooklyn"),
}

# Rough box around the city, used for sanity checks in the tests.
NYC_BOX = {"lat_min": 40.48, "lat_max": 40.93, "lon_min": -74.27, "lon_max": -73.68}  # the five boroughs

VEHICLE_TYPES = ["standard", "shared", "comfort", "xl", "black"]
VEHICLE_WEIGHTS = [50, 10, 18, 14, 8]
SURGE_VEHICLE_WEIGHTS = [42, 8, 17, 25, 8]  # groups leaving a game take more XLs

KM_PER_DEG_LAT = 111.0
KM_PER_DEG_LON = 111.0 * math.cos(math.radians(40.75))


def distance_km(lat1, lon1, lat2, lon2):
    """Straight-line distance. A flat approximation is fine inside one city."""
    dy = (lat2 - lat1) * KM_PER_DEG_LAT
    dx = (lon2 - lon1) * KM_PER_DEG_LON
    return math.hypot(dx, dy)


def move_point(lat, lon, north_km, east_km):
    return lat + north_km / KM_PER_DEG_LAT, lon + east_km / KM_PER_DEG_LON


def to_iso(epoch_seconds):
    """1765518000.123 -> '2025-12-12T05:40:00.123Z'"""
    dt = datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def zone_of(lat, lon):
    """H3 resolution 8 zone id of a point."""
    return h3.latlng_to_cell(lat, lon, H3_RES)


def typical_speed(epoch_seconds):
    """Median real taxi speed (km/h) at this hour of the day in New York (UTC-5)."""
    hour = (datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).hour - 5) % 24
    return SPEED_BY_HOUR[hour]


# ---------------------------------------------------------------------------
# Drivers
# ---------------------------------------------------------------------------

class Driver:
    def __init__(self, driver_id, borough, rng):
        self.id = driver_id
        self.borough = borough
        self.rng = rng
        self.lat, self.lon = self.random_spot()
        self.status = rng.choices(["on_trip", "idle", "offline"], weights=[60, 30, 10])[0]
        self.dest_lat, self.dest_lon = self.random_spot()
        self.speed = 0.0
        self.parked = rng.random() < 0.35  # some idle drivers wait instead of cruising
        self.next_stop = None              # drop point after picking up an app rider

    def random_spot(self):
        """A random point in one of this borough's taxi zones (busy zones more often)."""
        spots = HOTSPOTS[self.borough]
        name, lat, lon, _, radius = self.rng.choices(spots, weights=[h[3] for h in spots])[0]
        return move_point(lat, lon, self.rng.gauss(0, radius / 2), self.rng.gauss(0, radius / 2))

    def assign(self, pickup_lat, pickup_lon, drop_lat, drop_lon):
        """A rider booked in the app got this driver: drive to them, then to the drop."""
        self.status = "on_trip"
        self.parked = False
        self.dest_lat, self.dest_lon = pickup_lat, pickup_lon
        self.next_stop = (drop_lat, drop_lon)

    def start_trip(self):
        """Drive a rider somewhere. Real TLC trips: median ~3 km by road (~2.3 km straight)."""
        self.status = "on_trip"
        self.parked = False
        want = min(max(self.rng.lognormvariate(math.log(2.3), 0.6), 0.8), 15)
        best = None
        for _ in range(8):  # of 8 random spots, take the one closest to the wanted length
            spot = self.random_spot()
            gap = abs(distance_km(self.lat, self.lon, *spot) - want)
            if best is None or gap < best[0]:
                best = (gap, spot)
        self.dest_lat, self.dest_lon = best[1]

    def move(self, seconds, now, surge_venue=None):
        """Advance this driver by `seconds` of real time."""
        rng = self.rng

        # 1. Status changes (small chance every ping)
        if self.status == "idle":
            r = rng.random()
            if r < seconds / 600:              # gets a trip after ~10 minutes idle (~40% idle)
                self.start_trip()
            elif r < seconds / 600 + seconds / 14400:  # goes offline after ~4 hours
                self.status = "offline"
        elif self.status == "offline" and rng.random() < seconds / 1500:  # ~25 min break
            self.status = "idle"
            self.dest_lat, self.dest_lon = self.random_spot()

        # 2. Surge: idle drivers within 5 km head to the venue (25% of them per minute)
        if surge_venue and self.status == "idle":
            _, v_lat, v_lon, _ = surge_venue
            if distance_km(self.lat, self.lon, v_lat, v_lon) < 5 and rng.random() < 0.25 * seconds / 60:
                self.dest_lat, self.dest_lon = move_point(v_lat, v_lon, rng.gauss(0, 0.2), rng.gauss(0, 0.2))
                self.parked = False

        # 3. Speed in km/h
        if self.status == "offline" or (self.status == "idle" and self.parked):
            target = 0.0
        elif rng.random() < 0.12:              # red light / jam
            target = rng.uniform(0, 4)
        elif self.status == "on_trip":
            target = rng.gauss(1.0, 0.25) * typical_speed(now)   # real taxi speed this hour
        else:
            target = rng.gauss(0.6, 0.2) * typical_speed(now)    # cruising slower, looking for riders
        target = min(max(target, 0.0), 65.0)
        self.speed = 0.5 * self.speed + 0.5 * target   # no 0 -> 60 jumps

        # 4. Move toward the destination. Streets are not straight, so real progress
        #    is about 1/1.35 of the distance driven.
        step = self.speed * seconds / 3600 / 1.35
        left = distance_km(self.lat, self.lon, self.dest_lat, self.dest_lon)
        if left <= max(step, 0.02):
            self.lat, self.lon = self.dest_lat, self.dest_lon
            if self.next_stop:                 # picked up the app rider, now to the drop
                self.dest_lat, self.dest_lon = self.next_stop
                self.next_stop = None
                return
            if self.status == "on_trip":       # dropped the rider off
                self.status = "idle"
                self.parked = rng.random() < 0.35
            self.dest_lat, self.dest_lon = self.random_spot()
        elif step > 0:
            f = step / left
            self.lat += (self.dest_lat - self.lat) * f
            self.lon += (self.dest_lon - self.lon) * f


# ---------------------------------------------------------------------------
# The simulator: builds the events for each 100 ms tick
# ---------------------------------------------------------------------------

class Simulator:
    TICK = 0.1           # seconds per tick
    PING_EVERY = 3.0     # each driver pings every 3 s

    def __init__(self, rate=5000, late_frac=0.05, dup_frac=0.02, gps_noise_m=8.0,
                 gps_outlier_frac=0.002, late_min_s=5.0, late_max_s=60.0,
                 surge_venue="msg", surge_rps=250, min_drivers=2000, drivers=None, seed=42):
        self.rng = random.Random(seed)
        self.fake = Faker("en_US")
        self.fake.seed_instance(seed)

        self.late_frac = late_frac
        self.dup_frac = dup_frac
        self.gps_noise_m = gps_noise_m
        self.gps_outlier_frac = gps_outlier_frac
        self.late_min_s = late_min_s
        self.late_max_s = late_max_s
        self.surge_rps = surge_rps
        self.venue = VENUES[surge_venue]
        self.venue_zones = set(h3.grid_disk(zone_of(self.venue[1], self.venue[2]), 1))
        self.surge_on = False

        # How many drivers and requests per second give the target rate?
        # Duplicates count toward the rate, so the "real" events are rate / (1 + dup_frac).
        # 90% of real events are driver pings, 10% ride requests (at least 2,000 drivers).
        real = rate / (1 + dup_frac)
        if drivers is None:
            drivers = max(min_drivers, round(real * 0.9 * self.PING_EVERY))
        self.requests_per_s = max(0.0, real - drivers / self.PING_EVERY)

        # Faker makes the ids. Drivers are spread over the boroughs like the demand is.
        boroughs = self.rng.choices(list(BOROUGH_WEIGHTS), weights=list(BOROUGH_WEIGHTS.values()),
                                    k=drivers)
        ids = set()
        while len(ids) < drivers:
            ids.add(self.fake.bothify("DRV-NY-#######"))
        self.drivers = [Driver(i, b, self.rng) for i, b in zip(sorted(ids), boroughs)]
        self.rng.shuffle(self.drivers)
        self.driver_by_id = {d.id: d for d in self.drivers}
        self.riders = [self.fake.bothify("RDR-########") for _ in range(20000)]
        self.pickup_cum = list(itertools.accumulate(n for _, n in PICKUP_ZONES))

        # Drivers are split into 30 groups; one group pings each tick (30 x 0.1 s = 3 s).
        self.groups = int(round(self.PING_EVERY / self.TICK))
        self.tick_no = 0
        self.request_carry = 0.0
        self.surge_carry = 0.0
        self.waiting = []      # heap of (send_at, n, topic, key, json, is_late, is_dup)
        self.counter = 0
        self.stats = {"sent": 0, DRIVER_TOPIC: 0, REQUEST_TOPIC: 0, "late": 0, "dup": 0}

    # -- one tick ------------------------------------------------------------
    def tick(self, now):
        """Return the list of (topic, key, json_string) to send at time `now`."""
        out = []

        # 1. Driver pings for this group
        group = self.tick_no % self.groups
        venue = self.venue if self.surge_on else None
        for d in self.drivers[group::self.groups]:
            d.move(self.PING_EVERY, now, venue)
            lat, lon = self.add_gps_noise(d.lat, d.lon)
            speed = max(0.0, d.speed + self.rng.gauss(0, 1.5)) if d.speed > 0 else 0.0
            event = {
                "event_id": str(uuid.UUID(int=self.rng.getrandbits(128), version=4)),
                "driver_id": d.id,
                "lat": round(lat, 6),
                "lon": round(lon, 6),
                "speed_kmph": round(speed, 1),
                "status": d.status,
                "timestamp": to_iso(now),
            }
            self.send_or_hold(out, now, DRIVER_TOPIC, d.id, event)

        # 2. Normal ride requests (fractions carry over so the long-run rate is exact)
        self.request_carry += self.requests_per_s * self.TICK
        while self.request_carry >= 1:
            self.request_carry -= 1
            self.send_or_hold(out, now, REQUEST_TOPIC, *self.new_request(now, surge=False))

        # 3. Surge: extra requests from the venue's H3 zone
        if self.surge_on:
            self.surge_carry += self.surge_rps * self.TICK
            while self.surge_carry >= 1:
                self.surge_carry -= 1
                self.send_or_hold(out, now, REQUEST_TOPIC, *self.new_request(now, surge=True))

        # 4. Late events and duplicates whose time has come
        while self.waiting and self.waiting[0][0] <= now:
            _, _, topic, key, value, is_late, is_dup = heapq.heappop(self.waiting)
            out.append((topic, key, value))
            self.stats["late"] += is_late
            self.stats["dup"] += is_dup

        for topic, _, _ in out:
            self.stats[topic] += 1
        self.stats["sent"] += len(out)
        self.tick_no += 1
        return out

    def add_gps_noise(self, lat, lon):
        sigma_km = self.gps_noise_m / 1000
        north, east = self.rng.gauss(0, sigma_km), self.rng.gauss(0, sigma_km)
        if self.rng.random() < self.gps_outlier_frac:   # bad GPS fix (tall buildings)
            angle = self.rng.uniform(0, 2 * math.pi)
            jump = self.rng.uniform(0.15, 0.4)
            north += jump * math.cos(angle)
            east += jump * math.sin(angle)
        return move_point(lat, lon, north, east)

    def new_request(self, now, surge):
        if surge:
            # Pickup inside the venue's H3 cell or one of its 6 neighbours;
            # fans go home all over the city.
            cell = self.rng.choice(sorted(self.venue_zones))
            c_lat, c_lon = h3.cell_to_latlng(cell)
            p_lat, p_lon = move_point(c_lat, c_lon, self.rng.gauss(0, 0.1), self.rng.gauss(0, 0.1))
            from_zone = None
            weights = SURGE_VEHICLE_WEIGHTS
        else:
            # Pickup zone picked like real taxi pickups; drop zone like real trips from that zone.
            zone = self.rng.choices(PICKUP_ZONES, cum_weights=self.pickup_cum)[0][0]
            p_lat, p_lon = self.point_in(zone)
            from_zone = zone["zone_id"]
            weights = VEHICLE_WEIGHTS
        for _ in range(5):  # nobody books a ride under 1 km
            d_lat, d_lon = self.point_in(self.pick_drop_zone(from_zone))
            if distance_km(p_lat, p_lon, d_lat, d_lon) > 1:
                break
        request_id = self.fake.uuid4()
        event = {
            "event_id": str(uuid.UUID(int=self.rng.getrandbits(128), version=4)),
            "request_id": request_id,
            "rider_id": self.rng.choice(self.riders),
            "pickup_lat": round(p_lat, 6),
            "pickup_lon": round(p_lon, 6),
            "drop_lat": round(d_lat, 6),
            "drop_lon": round(d_lon, 6),
            "vehicle_type": self.rng.choices(VEHICLE_TYPES, weights=weights)[0],
            "timestamp": to_iso(now),
        }
        return request_id, event

    def pick_drop_zone(self, from_zone_id):
        """Where real trips from this zone go (or anywhere busy, for surge requests)."""
        choices = DESTINATIONS.get(from_zone_id) if from_zone_id else None
        if not choices:
            return self.rng.choices(PICKUP_ZONES, cum_weights=self.pickup_cum)[0][0]
        return self.rng.choices(choices, weights=[n for _, n in choices])[0][0]

    def point_in(self, zone):
        """A random point inside a taxi zone (around its centre, within its size)."""
        r = float(zone["radius_km"]) / 2
        return move_point(float(zone["lat"]), float(zone["lon"]), self.rng.gauss(0, r), self.rng.gauss(0, r))

    def send_or_hold(self, out, now, topic, key, event):
        """Send now, or hold back as a late event; maybe also queue a duplicate."""
        value = json.dumps(event)
        late = self.rng.random() < self.late_frac
        send_at = now
        if late:
            send_at = now + self.rng.uniform(self.late_min_s, self.late_max_s)
            self.hold(send_at, topic, key, value, is_late=True, is_dup=False)
        else:
            out.append((topic, key, value))
        if self.rng.random() < self.dup_frac:   # same bytes again, up to 2 s later
            self.hold(send_at + self.rng.uniform(0.05, 2.0), topic, key, value,
                      is_late=late, is_dup=True)

    def hold(self, send_at, topic, key, value, is_late, is_dup):
        self.counter += 1
        heapq.heappush(self.waiting, (send_at, self.counter, topic, key, value, is_late, is_dup))

    def warm_up(self, now):
        """Simulate the last minute without sending anything.

        Late events wait up to 60 s before they are sent. Without a warm-up the first
        minute would be ~5% below the target rate while that queue fills up.
        """
        span = self.late_max_s + 2
        steps = int(span / self.TICK)
        for i in range(steps):
            self.tick(now - span + i * self.TICK)
        self.stats = {k: 0 for k in self.stats}


# ---------------------------------------------------------------------------
# Where the events go
# ---------------------------------------------------------------------------

class KafkaOutput:
    def __init__(self, bootstrap):
        from confluent_kafka import Producer
        self.create_topics(bootstrap)
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "acks": "all",               # do not lose data if one broker dies
            "enable.idempotence": True,  # Kafka itself adds no extra duplicates
            "compression.type": "lz4",
            "linger.ms": 20,
        })
        self.errors = 0

    def create_topics(self, bootstrap):
        from confluent_kafka.admin import AdminClient, NewTopic
        admin = AdminClient({"bootstrap.servers": bootstrap})
        meta = admin.list_topics(timeout=30)
        replicas = min(3, len(meta.brokers))
        new = [NewTopic(t, num_partitions=6, replication_factor=replicas,
                        config={"min.insync.replicas": str(min(2, replicas))})
               for t in (DRIVER_TOPIC, REQUEST_TOPIC) if t not in meta.topics]
        for topic, future in (admin.create_topics(new).items() if new else []):
            try:
                future.result()
                print(f"created topic {topic}")
            except Exception as e:
                if "TOPIC_ALREADY_EXISTS" not in str(e):
                    raise

    def on_delivery(self, err, msg):
        if err:
            self.errors += 1

    def send(self, topic, key, value):
        while True:
            try:
                self.producer.produce(topic, key=key, value=value, on_delivery=self.on_delivery)
                return
            except BufferError:          # local queue full, wait a moment
                self.producer.poll(0.05)

    def flush(self):
        self.producer.poll(0)

    def close(self):
        self.producer.flush(30)


class PrintOutput:
    errors = 0

    def send(self, topic, key, value):
        print(f"{topic}\t{value}", flush=False)

    def flush(self):
        pass

    def close(self):
        pass


class NoOutput:
    errors = 0

    def send(self, topic, key, value):
        pass

    def flush(self):
        pass

    def close(self):
        pass


# ---------------------------------------------------------------------------
# Main loop: keeps the simulator in step with the wall clock
# ---------------------------------------------------------------------------

class AssignmentListener:
    """Listens to `booking_scored` (from ai_service.py). When a rider booked in the app
    (rider_id "WEB-...") gets a driver, that simulated driver drives to them for real."""

    def __init__(self, bootstrap):
        from confluent_kafka import Consumer
        self.consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"sim-assign-{os.getpid()}",
                                  "auto.offset.reset": "latest"})
        self.consumer.subscribe(["booking_scored"])

    def apply(self, sim, log=print):
        for m in self.consumer.consume(num_messages=100, timeout=0):
            if m.error():
                continue
            b = json.loads(m.value())
            driver = sim.driver_by_id.get(b.get("driver_id") or "")
            if driver and b["rider_id"].startswith("WEB-"):
                driver.assign(b["pickup_lat"], b["pickup_lon"], b["drop_lat"], b["drop_lon"])
                log(f"{driver.id} assigned to app rider {b['rider_id']}, driving to pickup")

    def close(self):
        self.consumer.close()


def run(sim, output, duration=None, surge_at=None, surge_for=300, stats_every=5.0, log=print,
        listener=None):
    log(f"{len(sim.drivers)} drivers ({len(sim.drivers) / 3:.0f} pings/s) + "
        f"{sim.requests_per_s:.0f} requests/s, late {sim.late_frac:.0%}, "
        f"duplicates {sim.dup_frac:.0%}, GPS noise {sim.gps_noise_m} m")

    t = time.time()
    sim.warm_up(t)
    start = time.time()
    # Warm-up took a few seconds of real time; move the waiting events along with it.
    sim.waiting = [(item[0] + (start - t),) + item[1:] for item in sim.waiting]
    heapq.heapify(sim.waiting)

    k = 0
    next_stats = start + stats_every
    last_sent, last_time = 0, start
    surge_until = None
    try:
        while duration is None or k * sim.TICK < duration:
            scheduled = start + k * sim.TICK
            wait = scheduled - time.time()
            if wait > 0:
                time.sleep(wait)
            k += 1

            # Surge on/off: by schedule, or by the SURGE_ON file
            elapsed = scheduled - start
            want = os.path.exists("SURGE_ON")
            if surge_at is not None and elapsed >= surge_at and surge_until is None:
                surge_until = scheduled + surge_for
            if surge_until is not None and scheduled < surge_until:
                want = True
            if want != sim.surge_on:
                sim.surge_on = want
                log(f"surge {'ON' if want else 'OFF'} at {sim.venue[0]}")

            if listener and k % 5 == 0:          # check for app bookings twice a second
                listener.apply(sim, log)
            for topic, key, value in sim.tick(scheduled):
                output.send(topic, key, value)
            output.flush()

            now = time.time()
            if now >= next_stats:
                s = sim.stats
                rate = (s["sent"] - last_sent) / (now - last_time)
                last_sent, last_time = s["sent"], now
                next_stats += stats_every
                log(f"{now - start:6.0f}s  {rate:6.0f} events/s  sent={s['sent']}  "
                    f"drivers={s[DRIVER_TOPIC]}  requests={s[REQUEST_TOPIC]}  late={s['late']}  "
                    f"dup={s['dup']}  surge={'ON' if sim.surge_on else 'off'}")
    except KeyboardInterrupt:
        pass
    finally:
        output.close()
        if listener:
            listener.close()

    seconds = k * sim.TICK
    result = dict(sim.stats, seconds=round(seconds, 1),
                  events_per_s=round(sim.stats["sent"] / max(seconds, 1e-9), 1),
                  errors=output.errors)
    log(f"done: {result}")
    return result


def main():
    p = argparse.ArgumentParser(description="RideFlow NYC event simulator")
    p.add_argument("--rate", type=float, default=5000, help="events per second, both topics (default 5000)")
    p.add_argument("--late", type=float, default=0.05, help="share of late events (default 0.05)")
    p.add_argument("--dup", type=float, default=0.02, help="share of duplicate events (default 0.02)")
    p.add_argument("--gps-noise", type=float, default=8.0, help="GPS noise in metres (default 8)")
    p.add_argument("--surge-at", type=float, help="start surge after this many seconds")
    p.add_argument("--surge-for", type=float, default=300, help="surge length in seconds (default 300)")
    p.add_argument("--venue", choices=list(VENUES), default="msg", help="surge venue (default msg)")
    p.add_argument("--duration", type=float, help="stop after this many seconds")
    p.add_argument("--sink", choices=["kafka", "print", "none"], default="kafka")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095"))
    p.add_argument("--seed", type=int, default=None, help="fix for a repeatable run (ids then repeat too)")
    a = p.parse_args()

    sim = Simulator(rate=a.rate, late_frac=a.late, dup_frac=a.dup, gps_noise_m=a.gps_noise,
                    surge_venue=a.venue, seed=a.seed)
    if a.sink == "kafka":
        output = KafkaOutput(a.bootstrap)
    elif a.sink == "print":
        output = PrintOutput()
    else:
        output = NoOutput()
    # With --sink print the events go to stdout, so status lines go to stderr.
    import sys
    log = (lambda m: print(m, file=sys.stderr, flush=True)) if a.sink == "print" else print
    listener = AssignmentListener(a.bootstrap) if a.sink == "kafka" else None
    run(sim, output, duration=a.duration, surge_at=a.surge_at, surge_for=a.surge_for, log=log,
        listener=listener)


if __name__ == "__main__":
    main()
