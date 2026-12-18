"""
Tests for the pipeline parts after the simulator (matching, surge, AI, forecast, web).

    pytest test_pipeline.py                         # logic only, no services needed
    REDIS_URL=redis://localhost:6379/0 pytest test_pipeline.py   # + matching against real Redis
"""

import os
import time

import h3
import pytest

MSG = (40.7505, -73.9934)            # Madison Square Garden


def match(i, driver_km=0.4, zone=None, vehicle="standard", status="matched"):
    lat, lon = MSG
    return {"request_id": f"r{i}", "rider_id": f"RDR-{i}", "vehicle_type": vehicle,
            "pickup_lat": lat, "pickup_lon": lon, "drop_lat": 40.7794, "drop_lon": -73.9632,
            "pickup_zone": zone or h3.latlng_to_cell(lat, lon, 8),
            "driver_id": "DRV-1" if status == "matched" else None,
            "driver_lat": lat + driver_km / 111, "driver_lon": lon, "driver_km": driver_km,
            "status": status, "timestamp": "2026-12-12T12:00:00.000Z"}


# ---------------------------------------------------------------- AI: ETA model
@pytest.fixture(scope="module")
def scorer():
    if not os.path.exists("models/eta_model.joblib"):
        pytest.skip("run train_eta.py first")
    from ai_service import EtaScorer
    return EtaScorer()


def test_eta_has_honest_range(scorer):
    b = scorer.score([match(1)])[0]
    assert 0 < b["pickup_eta_min"] <= b["pickup_eta_p90_min"]
    assert 0 < b["trip_eta_min"] <= b["trip_eta_p90_min"]


def test_closer_driver_arrives_sooner(scorer):
    near, far = scorer.score([match(1, driver_km=0.2), match(2, driver_km=2.8)])
    assert near["pickup_eta_min"] < far["pickup_eta_min"]


def test_trip_eta_is_realistic_for_manhattan(scorer):
    b = scorer.score([match(1)])[0]          # MSG -> Upper East Side, ~5.5 km by road
    assert 8 <= b["trip_eta_min"] <= 40
    assert 4 <= b["trip_km"] <= 7


def test_surge_multiplies_fare(scorer):
    zone = h3.latlng_to_cell(*MSG, 8)
    calm = scorer.score([match(1)])[0]
    busy = scorer.score([match(1)], surge={zone: "2.0"})[0]
    assert busy["surge"] == 2.0
    assert busy["fare_usd"] == pytest.approx(calm["fare_usd"] * 2, rel=0.01)


def test_bigger_car_costs_more(scorer):
    std, black = scorer.score([match(1, vehicle="standard"), match(2, vehicle="black")])
    assert black["fare_usd"] > std["fare_usd"]


def test_no_driver_still_gets_trip_eta(scorer):
    b = scorer.score([match(1, status="no_driver_nearby")])[0]
    assert b["pickup_eta_min"] is None and b["trip_eta_min"] > 0


def test_scoring_is_fast(scorer):
    batch = [match(i) for i in range(500)]
    scorer.score(batch)                       # warm up
    t = time.time()
    scorer.score(batch)
    assert (time.time() - t) * 1000 < 500     # brief: AI scoring p95 < 500 ms


# ---------------------------------------------------------------- surge engine
def test_flooded_zone_surges_and_quiet_zone_does_not():
    from surge_engine import compute_surge
    venue = h3.latlng_to_cell(*MSG, 8)
    quiet = h3.latlng_to_cell(40.70, -73.80, 8)
    requests, idle = {}, {}
    for z in list(h3.grid_disk(venue, 1)) + list(h3.grid_disk(quiet, 1)):
        requests[z], idle[z] = 50, 10
    requests[venue] = 2000                   # match just ended
    s = compute_surge(idle, requests)
    assert s[venue][0] > 1.0
    assert s[quiet][0] == 1.0


def test_surge_moves_gradually_and_is_capped():
    from surge_engine import MAX_STEP, MAX_SURGE, compute_surge
    venue = h3.latlng_to_cell(*MSG, 8)
    requests = {z: 10 for z in h3.grid_disk(venue, 3)}
    idle = {z: 10 for z in h3.grid_disk(venue, 3)}
    requests[venue] = 100000
    first = compute_surge(idle, requests)[venue][0]
    assert first <= 1.0 + MAX_STEP
    prev = {venue: first}
    for _ in range(10):
        prev = {venue: compute_surge(idle, requests, prev)[venue][0]}
    assert prev[venue] == MAX_SURGE


# ---------------------------------------------------------------- demand forecast + hints
@pytest.fixture(scope="module")
def forecaster():
    if not os.path.exists("models/demand_model.joblib"):
        pytest.skip("run demand_forecast.py train first")
    from demand_forecast import Forecaster
    return Forecaster()


def test_forecast_counts_and_grows_flood(forecaster):
    import uuid
    venue = h3.latlng_to_cell(*MSG, 8)
    for _ in range(300):
        forecaster.add({"request_id": str(uuid.uuid4()), "pickup_lat": MSG[0], "pickup_lon": MSG[1]})
    forecaster.add({"request_id": "same", "pickup_lat": MSG[0], "pickup_lon": MSG[1]})
    forecaster.add({"request_id": "same", "pickup_lat": MSG[0], "pickup_lon": MSG[1]})  # duplicate
    rows = forecaster.forecast(time.time() + 60)       # the minute is now complete
    venue_row = next(r for r in rows if r["zone"] == venue)
    assert venue_row["last_10min"] == 301 * 10       # 1 minute seen, scaled to 10
    assert venue_row["forecast_30min"] > 0
    assert 0.5 <= venue_row["growth"] <= 2.0


def test_hints_move_idle_drivers_toward_coming_demand(forecaster):
    venue = h3.latlng_to_cell(*MSG, 8)
    neighbour = next(iter(h3.grid_ring(venue, 1)))
    far = h3.latlng_to_cell(40.70, -73.80, 8)
    rows = [{"zone": venue, "forecast_30min": 1000}, {"zone": neighbour, "forecast_30min": 10},
            {"zone": far, "forecast_30min": 10}]
    idle = {venue: 2, neighbour: 40, far: 40}
    hints = forecaster.hints(rows, idle)
    assert hints and all(h["to_zone"] == venue for h in hints)
    assert hints[0]["from_zone"] == neighbour        # nearby drivers, not across the city
    assert all(h["from_zone"] != far for h in hints)


# ---------------------------------------------------------------- matching (needs Redis)
@pytest.fixture
def redis_client():
    url = os.environ.get("REDIS_URL")
    if not url:
        pytest.skip("set REDIS_URL to run matching tests")
    import redis
    r = redis.Redis.from_url(url)
    r.ping()
    key = "drivers:idle"
    saved = r.dump(key)
    r.delete(key)
    yield r
    r.delete(key)
    if saved:
        r.restore(key, 0, saved)


def test_matching_picks_nearest_free_driver_within_3km(redis_client):
    from matching_service import MATCH_LUA, match_batch
    r = redis_client
    lat, lon = MSG
    r.geoadd("drivers:idle", (lon, lat + 0.5 / 111, "T-NEAR"))     # 0.5 km
    r.geoadd("drivers:idle", (lon, lat + 1.5 / 111, "T-MID"))      # 1.5 km
    r.geoadd("drivers:idle", (lon, lat + 5.0 / 111, "T-FAR"))      # 5 km: too far
    script = r.register_script(MATCH_LUA)
    reqs = [{"request_id": f"t-{time.time()}-{i}", "rider_id": "RDR-t", "pickup_lat": lat, "pickup_lon": lon,
             "drop_lat": 40.78, "drop_lon": -73.96, "vehicle_type": "standard",
             "timestamp": "2026-12-12T12:00:00Z"} for i in range(3)]
    out, dups = match_batch(r, script, reqs, hold_s=5)
    assert [m["driver_id"] for m in out] == ["T-NEAR", "T-MID", None]   # nobody gets the same car
    assert out[0]["driver_km"] == pytest.approx(0.5, abs=0.05)
    assert out[2]["status"] == "no_driver_nearby"
    again, dups = match_batch(r, script, reqs[:1], hold_s=5)           # duplicate event
    assert again == [] and dups == 1
    for d in ("T-NEAR", "T-MID"):
        r.delete(f"hold:{d}")


# ---------------------------------------------------------------- topics
def test_every_topic_is_declared_once():
    from topics import TOPICS
    for t in ("driver_location", "ride_request", "ride_matched", "booking_scored",
              "zone_surge", "zone_stats", "demand_forecast", "reposition_hints", "pipeline_metrics"):
        assert t in TOPICS
