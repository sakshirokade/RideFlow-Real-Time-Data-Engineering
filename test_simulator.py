"""
Tests for simulator.py.   Run:  pytest test_simulator.py -v

Most tests drive the simulator with a fake clock (fast and repeatable).
Two tests run it in real time to prove the events/s rate.
The last test needs Kafka:  KAFKA_BOOTSTRAP=localhost:9092 pytest test_simulator.py
"""

import json
import os
import time
from collections import Counter, defaultdict
from datetime import datetime

import h3
import pytest

from simulator import (DRIVER_TOPIC, NYC_BOX, REQUEST_TOPIC, VEHICLE_TYPES, KafkaOutput,
                       NoOutput, Simulator, distance_km, run)

T0 = 1_765_000_000.0  # fake clock start


def ts(iso):
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def simulate(seconds, **settings):
    """Run the simulator on a fake clock. Returns (sim, [(sent_at, topic, key, event)])."""
    settings.setdefault("rate", 1000)
    sim = Simulator(**settings)
    sent = []
    for i in range(int(seconds / sim.TICK)):
        now = T0 + i * sim.TICK
        for topic, key, value in sim.tick(now):
            sent.append((now, topic, key, json.loads(value)))
    return sim, sent


@pytest.fixture(scope="module")
def two_minutes():
    """150 s at 1,000 events/s with 10% late and 5% duplicates (bigger, so they are easy to measure)."""
    return simulate(150, late_frac=0.10, dup_frac=0.05, seed=7)


# ---------------------------------------------------------------- rate

def test_rate_on_fake_clock(two_minutes):
    sim, sent = two_minutes
    in_window = [x for x in sent if T0 + 80 <= x[0] < T0 + 140]   # after late queue filled up
    assert len(in_window) / 60 == pytest.approx(1000, rel=0.02)


@pytest.mark.parametrize("rate", [2000, 5000])
def test_rate_in_real_time(rate):
    sim = Simulator(rate=rate)
    result = run(sim, NoOutput(), duration=6, stats_every=1e9, log=lambda m: None)
    assert result["events_per_s"] == pytest.approx(rate, rel=0.03)


def test_driver_and_request_mix(two_minutes):
    sim, sent = two_minutes
    window = [x for x in sent if T0 + 80 <= x[0] < T0 + 140]
    drivers = sum(1 for x in window if x[1] == DRIVER_TOPIC) / 60
    requests = sum(1 for x in window if x[1] == REQUEST_TOPIC) / 60
    assert drivers == pytest.approx(len(sim.drivers) / 3 * 1.05, rel=0.03)
    assert requests == pytest.approx(sim.requests_per_s * 1.05, rel=0.1)


# ---------------------------------------------------------------- data

def test_event_fields(two_minutes):
    _, sent = two_minutes
    for _, topic, key, e in sent[:20000]:
        if topic == DRIVER_TOPIC:
            assert set(e) == {"event_id", "driver_id", "lat", "lon", "speed_kmph", "status", "timestamp"}
            assert e["status"] in ("idle", "on_trip", "offline")
            assert 0 <= e["speed_kmph"] < 100
            assert key == e["driver_id"]
        else:
            assert set(e) == {"event_id", "request_id", "rider_id", "pickup_lat", "pickup_lon",
                              "drop_lat", "drop_lon", "vehicle_type", "timestamp"}
            assert e["vehicle_type"] in VEHICLE_TYPES
            assert key == e["request_id"]


def test_everything_is_in_new_york(two_minutes):
    _, sent = two_minutes
    for _, topic, _, e in sent:
        points = [(e["lat"], e["lon"])] if topic == DRIVER_TOPIC else \
                 [(e["pickup_lat"], e["pickup_lon"]), (e["drop_lat"], e["drop_lon"])]
        for lat, lon in points:
            assert NYC_BOX["lat_min"] < lat < NYC_BOX["lat_max"]
            assert NYC_BOX["lon_min"] < lon < NYC_BOX["lon_max"]


def test_2000_plus_drivers_each_ping_every_3_seconds(two_minutes):
    sim, sent = two_minutes
    pings = defaultdict(set)
    for _, topic, _, e in sent:
        t = ts(e["timestamp"])
        if topic == DRIVER_TOPIC and T0 + 30 <= t < T0 + 60:
            pings[e["driver_id"]].add(round(t, 1))
    assert len(pings) == len(sim.drivers) >= 2000
    assert all(len(p) == 10 for p in pings.values())         # 30 s / 3 s = 10 pings
    one = sorted(next(iter(pings.values())))
    assert all(abs(b - a - 3.0) < 0.01 for a, b in zip(one, one[1:]))


def test_drivers_move_at_city_speeds():
    sim = Simulator(rate=1000, seed=3)
    before = {d.id: (d.lat, d.lon) for d in sim.drivers}
    for i in range(60):                                       # 6 s = 2 pings each
        sim.tick(T0 + i * sim.TICK)
    speeds = sorted(distance_km(*before[d.id], d.lat, d.lon) / (6 / 3600) for d in sim.drivers)
    assert speeds[int(len(speeds) * 0.99)] < 60               # nobody teleports
    assert sum(s > 1 for s in speeds) > len(speeds) * 0.3     # plenty are moving


def test_gps_noise():
    sim = Simulator(rate=1000, gps_noise_m=30, gps_outlier_frac=0, seed=5)
    errors = []
    for _ in range(100):
        lat, lon = sim.add_gps_noise(40.75, -73.98)
        errors.append(distance_km(40.75, -73.98, lat, lon) * 1000)
    errors.sort()
    assert 20 < errors[50] < 50                               # median ~35 m for 30 m noise


def test_gps_outliers():
    sim = Simulator(rate=1000, gps_noise_m=5, gps_outlier_frac=0.05, seed=5)
    jumps = sum(distance_km(40.75, -73.98, *sim.add_gps_noise(40.75, -73.98)) > 0.12
                for _ in range(10000))
    assert jumps / 10000 == pytest.approx(0.05, abs=0.01)


def test_ids_are_unique():
    sim = Simulator(rate=1000)
    ids = [d.id for d in sim.drivers]
    assert len(ids) == len(set(ids)) and ids[0].startswith("DRV-NY-")


# ---------------------------------------------------------------- late events

def deliveries(sent, t_from, t_to):
    """event_id -> [(sent_at, event_time), ...] for events that happened in [t_from, t_to)."""
    out = defaultdict(list)
    for sent_at, _, _, e in sent:
        t = ts(e["timestamp"])
        if t_from <= t < t_to:
            out[e["event_id"]].append((sent_at, t))
    return out


def test_late_fraction_and_delay(two_minutes):
    _, sent = two_minutes
    d = deliveries(sent, T0, T0 + 60)               # by 150 s every late event has arrived
    delays = [min(v)[0] - v[0][1] for v in d.values()]
    late = [x for x in delays if x > 1]
    assert len(late) / len(delays) == pytest.approx(0.10, abs=0.01)
    assert 5 <= min(late) and max(late) <= 60


def test_late_events_arrive_out_of_order(two_minutes):
    _, sent = two_minutes
    newest = {}
    out_of_order = 0
    for _, topic, key, e in sent:
        t = ts(e["timestamp"])
        if key in newest and t < newest[key]:
            out_of_order += 1
        newest[key] = max(t, newest.get(key, t))
    assert out_of_order > 100


# ---------------------------------------------------------------- duplicates

def test_duplicate_fraction(two_minutes):
    _, sent = two_minutes
    d = deliveries(sent, T0, T0 + 60)
    twice = sum(len(v) == 2 for v in d.values())
    assert max(len(v) for v in d.values()) == 2
    assert twice / len(d) == pytest.approx(0.05, abs=0.006)


def test_duplicates_are_exact_copies_sent_within_2s(two_minutes):
    _, sent = two_minutes
    copies = defaultdict(list)
    for sent_at, _, _, e in sent:
        copies[e["event_id"]].append((sent_at, json.dumps(e, sort_keys=True)))
    pairs = [v for v in copies.values() if len(v) == 2]
    assert pairs
    for (t1, a), (t2, b) in pairs:
        assert a == b
        assert abs(t2 - t1) <= 2.1


def test_no_late_and_no_duplicates_when_switched_off():
    _, sent = simulate(20, late_frac=0, dup_frac=0)
    ids = [e["event_id"] for *_, e in sent]
    assert len(ids) == len(set(ids))
    assert all(abs(sent_at - ts(e["timestamp"])) < 0.001 for sent_at, _, _, e in sent)


# ---------------------------------------------------------------- surge

def venue_requests(sim, sent, t_from, t_to):
    return sum(1 for t, topic, _, e in sent if topic == REQUEST_TOPIC and t_from <= t < t_to
               and h3.latlng_to_cell(e["pickup_lat"], e["pickup_lon"], 8) in sim.venue_zones)


@pytest.mark.parametrize("venue", ["msg", "yankee", "barclays"])
def test_surge_floods_the_venue_zone(venue):
    sim = Simulator(rate=1000, late_frac=0, dup_frac=0, surge_venue=venue, surge_rps=200)
    sent = []
    for i in range(400):                                      # 40 s, surge on for the last 20 s
        now = T0 + i * sim.TICK
        sim.surge_on = i >= 200
        sent += [(now, topic, key, json.loads(v)) for topic, key, v in sim.tick(now)]
    before = venue_requests(sim, sent, T0, T0 + 20) / 20
    during = venue_requests(sim, sent, T0 + 20, T0 + 40) / 20
    assert during > before + 180 and during > 5 * before


def test_surge_pulls_drivers_to_the_venue():
    def heading_there(sim):
        _, lat, lon, _ = sim.venue
        return sum(distance_km(d.dest_lat, d.dest_lon, lat, lon) < 0.8 for d in sim.drivers)

    normal = Simulator(rate=1000, seed=4)
    surge = Simulator(rate=1000, seed=4)
    surge.surge_on = True
    for i in range(1200):                                     # 2 minutes
        normal.tick(T0 + i * 0.1)
        surge.tick(T0 + i * 0.1)
    # Penn Station is next door, so some drivers head there anyway; surge adds many more.
    assert heading_there(surge) > 1.4 * heading_there(normal)


# ---------------------------------------------------------------- Kafka (optional)

@pytest.mark.skipif(not os.environ.get("KAFKA_BOOTSTRAP"), reason="set KAFKA_BOOTSTRAP to run")
def test_5000_events_per_second_into_kafka():
    from confluent_kafka import Consumer, TopicPartition
    bootstrap = os.environ["KAFKA_BOOTSTRAP"]
    output = KafkaOutput(bootstrap)

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"test-{time.time()}"})
    start_at = []
    for topic in (DRIVER_TOPIC, REQUEST_TOPIC):
        for p in consumer.list_topics(topic, timeout=10).topics[topic].partitions:
            _, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            start_at.append(TopicPartition(topic, p, high))
    consumer.assign(start_at)

    result = run(Simulator(rate=5000), output, duration=10, stats_every=1e9, log=lambda m: None)
    assert result["errors"] == 0
    assert result["events_per_s"] == pytest.approx(5000, rel=0.03)

    received = 0
    deadline = time.time() + 30
    while received < result["sent"] and time.time() < deadline:
        received += sum(1 for m in consumer.consume(5000, timeout=1) if not m.error())
    consumer.close()
    assert received == result["sent"]        # every event reached Kafka


# ---------------------------------------------------------------- real TLC data

def test_requests_follow_real_taxi_pickups():
    """Simulated pickups land in the same busy zones as the real TLC trips."""
    import simulator
    zones = {z["zone_id"]: z for z, _ in simulator.PICKUP_ZONES}
    real_top = [z["zone_id"] for z, _ in sorted(simulator.PICKUP_ZONES, key=lambda x: -x[1])[:10]]

    def nearest_zone(lat, lon):
        return min(zones, key=lambda k: distance_km(lat, lon, float(zones[k]["lat"]), float(zones[k]["lon"])))

    _, sent = simulate(30, late_frac=0, dup_frac=0, seed=9)
    pickups = Counter(nearest_zone(e["pickup_lat"], e["pickup_lon"])
                      for _, topic, _, e in sent if topic == REQUEST_TOPIC)
    sim_top = [z for z, _ in pickups.most_common(10)]
    assert len(set(sim_top) & set(real_top)) >= 6


def test_drivers_use_real_speed_for_the_hour():
    import simulator
    assert len(simulator.SPEED_BY_HOUR) == 24
    sim = Simulator(rate=1000, seed=6)
    for i in range(300):
        sim.tick(T0 + i * sim.TICK)
    on_trip = sorted(d.speed for d in sim.drivers if d.status == "on_trip" and d.speed > 4)
    median = on_trip[len(on_trip) // 2]
    assert median == pytest.approx(simulator.typical_speed(T0), rel=0.25)


def test_stream_trips_turns_a_row_into_a_message():
    from stream_trips import load_zones, to_message
    row = {"tpep_pickup_datetime": datetime(2026, 1, 1, 0, 54, 4),
           "tpep_dropoff_datetime": datetime(2026, 1, 1, 0, 59, 37),
           "trip_distance": 0.97, "PULocationID": 161, "DOLocationID": 132,
           "fare_amount": 7.2, "passenger_count": float("nan")}
    msg = to_message(row, "t-1", load_zones("nyc_zones.csv"))
    assert msg["pickup_datetime"] == "2026-01-01T00:54:04"
    assert msg["pickup_zone"] == "Midtown Center" and msg["dropoff_zone"] == "JFK Airport"
    assert msg["trip_distance_km"] == pytest.approx(1.561, abs=0.001)
    assert msg["passenger_count"] is None
    json.dumps(msg)  # must be valid JSON


def test_reference_data_from_tlc_trips():
    """Base fares and trip history are built from real TLC trips (skipped without the file)."""
    import glob
    files = glob.glob("yellow_tripdata_*.parquet") + glob.glob("/mnt/project-files/yellow_tripdata_*.parquet")
    if not files:
        pytest.skip("no TLC parquet file next to the tests")
    import reference_data as rd
    trips, zones = rd.load_trips(files[0])
    fares, n = rd.learn_base_fares(trips)
    std = fares.set_index("vehicle_type").loc["standard"]
    assert n > 1000 and 1 < std.base_fare < 6 and 1 < std.per_km < 3
    hist = rd.build_history(trips.sample(50000, random_state=1), zones, fares, days=2,
                            trips_per_day=1000, end_day=datetime(2026, 12, 12).date())
    assert 1500 < len(hist) < 2600
    assert hist.status.value_counts(normalize=True)["completed"] == pytest.approx(0.92, abs=0.03)
    assert all(h3.get_resolution(c) == 8 for c in hist.pickup_h3.head(100))
    done = hist[hist.status == "completed"]
    assert done.fare_usd.notna().all() and (done.dropoff_at > done.pickup_at).all()
