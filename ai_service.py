"""
RideFlow AI service - the ETA model served inside the live pipeline.

    ride_matched (Kafka) -> ai_service -> booking_scored (Kafka) -> web_server -> browsers
                               |
                  models/eta_model.joblib    (trained by train_eta.py on real NYC TLC trips)
                  Redis zone:surge           (written by surge_engine.py every 30 s)

For every matched booking it predicts, with one model call per micro-batch:
  pickup ETA   driver -> rider      typical (p50) and "almost surely by" (p90) minutes
  trip ETA     pickup -> drop       typical (p50) and p90 minutes
and prices the trip: base fare per vehicle type (data/base_fares.csv) x zone surge.

It also sends its own health to `pipeline_metrics` every 5 s:
  scored/s, scoring p95 (Kafka receive -> scored), event -> scored p95, matched share.

    python ai_service.py
"""

import os
os.environ.setdefault("OMP_NUM_THREADS", "1")   # small batches: 1 thread is fastest

import argparse
import json
import math
import time
from collections import deque
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import joblib
import numpy as np
import pandas as pd

from train_eta import make_features

ROAD_FACTOR = 1.35          # road km per straight-line km (NYC grid)
NEW_YORK = ZoneInfo("America/New_York")


def epoch(iso):
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def iso(t):
    return datetime.fromtimestamp(t, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def km_between(lat1, lon1, lat2, lon2):
    dy = (lat2 - lat1) * 111.0
    dx = (lon2 - lon1) * 111.0 * math.cos(math.radians(40.75))
    return math.hypot(dx, dy)


def p95(values):
    return round(float(np.percentile(values, 95)), 1) if len(values) else None


class EtaScorer:
    """Model + fares, no Kafka (easy to test)."""

    def __init__(self, model_path="models/eta_model.joblib", fares_path="data/base_fares.csv",
                 profile_path="nyc_profile.json"):
        model = joblib.load(model_path)
        self.p50, self.p90 = model["p50"], model["p90"]
        self.fares = pd.read_csv(fares_path).set_index("vehicle_type").to_dict("index")
        with open(profile_path) as f:
            self.speed_by_hour = json.load(f)["median_speed_kmph_by_hour"]   # real TLC speeds

    def score(self, matches, surge=None, now=None):
        """matches: ride_matched events. surge: {h3 zone: multiplier}. Returns booking_scored."""
        if not matches:
            return []
        surge = surge or {}
        now = now or time.time()
        ny = datetime.fromtimestamp(now, tz=NEW_YORK)
        hour, weekday = ny.hour, ny.weekday()

        # one model call for every pickup leg and every trip leg in the batch
        legs = []
        for m in matches:
            if m.get("driver_id"):
                legs.append((m["driver_lat"], m["driver_lon"], m["pickup_lat"], m["pickup_lon"]))
            else:
                legs.append((m["pickup_lat"], m["pickup_lon"], m["pickup_lat"], m["pickup_lon"]))
        for m in matches:
            legs.append((m["pickup_lat"], m["pickup_lon"], m["drop_lat"], m["drop_lon"]))
        a = np.array(legs, dtype=float)
        x = make_features(a[:, 0], a[:, 1], a[:, 2], a[:, 3], hour, weekday)
        p50 = np.maximum(self.p50.predict(x), 1.0)
        p90 = np.maximum(self.p90.predict(x), p50 + 0.5)
        n = len(matches)

        # TLC only knows zones, so the model never saw 200 m pickups. Cap a pickup at
        # driving time at this hour's real median speed (+1 min to pull over).
        speed = self.speed_by_hour[hour]
        for i, m in enumerate(matches):
            if m.get("driver_id"):
                physics = 1 + m["driver_km"] * ROAD_FACTOR / speed * 60
                if physics < p50[i]:
                    ratio = p90[i] / p50[i]
                    p50[i], p90[i] = physics, physics * ratio

        out = []
        for i, m in enumerate(matches):
            mult = float(surge.get(m["pickup_zone"], 1.0))
            trip_km = km_between(m["pickup_lat"], m["pickup_lon"], m["drop_lat"], m["drop_lon"]) * ROAD_FACTOR
            f = self.fares.get(m["vehicle_type"], self.fares["standard"])
            fare = max((f["base_fare"] + f["per_km"] * trip_km + f["per_min"] * p50[n + i]) * mult,
                       f["min_fare"])
            matched = bool(m.get("driver_id"))
            out.append({
                "request_id": m["request_id"], "rider_id": m["rider_id"],
                "vehicle_type": m["vehicle_type"],
                "pickup_lat": m["pickup_lat"], "pickup_lon": m["pickup_lon"],
                "drop_lat": m["drop_lat"], "drop_lon": m["drop_lon"],
                "pickup_zone": m["pickup_zone"],
                "driver_id": m.get("driver_id"),
                "driver_lat": m.get("driver_lat"), "driver_lon": m.get("driver_lon"),
                "driver_km": m.get("driver_km"),
                "pickup_eta_min": round(float(p50[i]), 1) if matched else None,
                "pickup_eta_p90_min": round(float(p90[i]), 1) if matched else None,
                "trip_eta_min": round(float(p50[n + i]), 1),
                "trip_eta_p90_min": round(float(p90[n + i]), 1),
                "trip_km": round(trip_km, 2),
                "surge": mult,
                "fare_usd": round(fare, 2),
                "status": m["status"],
                "request_time": m["timestamp"],
                "matched_at": m.get("matched_at"),
            })
        return out


def main():
    p = argparse.ArgumentParser(description="RideFlow AI service (ETA model in the pipeline)")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095"))
    p.add_argument("--redis", default=os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    p.add_argument("--model", default="models/eta_model.joblib")
    p.add_argument("--fares", default="data/base_fares.csv")
    p.add_argument("--duration", type=float)
    a = p.parse_args()

    import redis
    from confluent_kafka import Consumer, Producer
    from topics import ensure_topics, safe_commit

    ensure_topics(a.bootstrap)
    r = redis.Redis.from_url(a.redis, decode_responses=True)
    consumer = Consumer({"bootstrap.servers": a.bootstrap, "group.id": "rideflow-ai",
                         "auto.offset.reset": "latest", "enable.auto.commit": False})
    consumer.subscribe(["ride_matched"])
    producer = Producer({"bootstrap.servers": a.bootstrap, "acks": "all",
                         "enable.idempotence": True, "linger.ms": 5})
    scorer = EtaScorer(a.model, a.fares)
    print(f"AI service ready: model {a.model}, ride_matched -> booking_scored", flush=True)

    surge, surge_read = {}, 0.0
    score_ms, e2e_ms = deque(maxlen=5000), deque(maxlen=5000)
    scored = matched = 0
    start = last_report = time.time()
    window_scored = window_matched = 0
    try:
        while a.duration is None or time.time() - start < a.duration:
            msgs = consumer.consume(num_messages=1000, timeout=0.05)
            got = time.time()
            batch = [json.loads(m.value()) for m in msgs if not m.error()]
            if got - surge_read > 2:                       # surge changes every 30 s
                surge, surge_read = r.hgetall("zone:surge"), got
            if batch:
                out = scorer.score(batch, surge, got)
                done = time.time()
                for b in out:
                    b["scored_at"] = iso(done)
                    b["scoring_ms"] = round((done - got) * 1000, 2)
                    score_ms.append(b["scoring_ms"])
                    lag = (done - epoch(b["request_time"])) * 1000
                    if lag < 4000:                         # leave out deliberately late events
                        e2e_ms.append(lag)
                    producer.produce("booking_scored", key=b["request_id"], value=json.dumps(b))
                producer.flush(5)
                safe_commit(consumer)        # input done only after output is safe
                scored += len(out)
                window_scored += len(out)
                hits = sum(b["status"] == "matched" for b in out)
                matched += hits
                window_matched += hits
            producer.poll(0)

            now = time.time()
            if now - last_report >= 5:
                m = {"source": "ai_service", "time": now,
                     "scored_per_s": round(window_scored / (now - last_report), 1),
                     "scoring_p95_ms": p95(list(score_ms)),
                     "event_to_score_p95_ms": p95(list(e2e_ms)),
                     "matched_share": round(window_matched / max(window_scored, 1), 3),
                     "surge_zones": len(surge)}
                producer.produce("pipeline_metrics", value=json.dumps(m))
                print(f"scored {scored} ({m['scored_per_s']}/s, matched {m['matched_share']:.0%}) | "
                      f"scoring p95 {m['scoring_p95_ms']} ms | event->score p95 {m['event_to_score_p95_ms']} ms | "
                      f"surge zones {len(surge)}", flush=True)
                window_scored = window_matched = 0
                last_report = now
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        consumer.close()


if __name__ == "__main__":
    main()
