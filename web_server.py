"""
RideFlow web server - the rider app and the ops dashboard.

    python web_server.py            # then open http://localhost:8000 (rider) and /ops (ops)

Everything on screen is pushed live over WebSockets from Kafka (no page refresh,
nothing pre-recorded):

  rider app  (/)     pick pickup + drop on the map, choose a vehicle, Request ride.
                     The booking goes into Kafka as a normal ride_request, the AI
                     service scores it, and the rider sees driver, fare and ETAs; then
                     the driver's real GPS pings move it across the map.
  ops        (/ops)  live demand, supply and surge per H3 zone (heatmap), 30-min demand
                     forecast, driver repositioning hints, and the metrics panel:
                     events/s, consumer lag per service, scoring and event -> screen p95.
"""

import argparse
import asyncio
import json
import os
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timezone

import h3
import numpy as np
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

HERE = os.path.dirname(os.path.abspath(__file__))
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

app = FastAPI(title="RideFlow")
app.mount("/static", StaticFiles(directory=os.path.join(HERE, "web")), name="static")   # Leaflet, served locally
loop = None                       # the server's asyncio loop (set on startup)
riders = {}                       # rider_id -> set of WebSocket queues
ops_clients = set()               # WebSocket queues of open ops dashboards
watched_drivers = {}              # driver_id -> rider_id (drivers on an app booking)
recent_bookings = deque(maxlen=12)
push_latency_ms = deque(maxlen=5000)
last_metrics = {}
last_zones = {"zones": []}
last_forecast = {"zones": []}
last_hints = {"hints": []}
ai_metrics = {}
producer = None


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def epoch(iso):
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


_boundaries = {}


def _load_names():
    """H3 cell -> TLC taxi zone name (from prepare_data.py), plus zone centroids."""
    import csv
    cells, centroids = {}, []
    with open(os.path.join(HERE, "nyc_h3_zones.csv")) as f:
        for row in csv.DictReader(f):
            cells[row["h3_cell"]] = row["zone"]
    with open(os.path.join(HERE, "nyc_zones.csv")) as f:
        for row in csv.DictReader(f):
            centroids.append((float(row["lat"]), float(row["lon"]), row["zone"]))
    return cells, centroids


_cell_names, _centroids = _load_names()


def zone_name(cell):
    """Human name for an H3 cell: its TLC zone, or the nearest one."""
    if cell not in _cell_names:
        lat, lon = h3.cell_to_latlng(cell)
        _cell_names[cell] = min(_centroids, key=lambda z: (z[0] - lat) ** 2 + ((z[1] - lon) * 0.76) ** 2)[2]
    return _cell_names[cell]


def boundary(cell):
    """Polygon of an H3 cell as [[lat, lon], ...] (cached)."""
    if cell not in _boundaries:
        _boundaries[cell] = [[round(a, 5), round(b, 5)] for a, b in h3.cell_to_boundary(cell)]
    return _boundaries[cell]


def push(queues, message):
    """Send a message to some WebSocket clients, from any thread."""
    text = json.dumps(message)
    for q in list(queues):
        loop.call_soon_threadsafe(q.put_nowait, text)


# ---------------------------------------------------------------------------
# Kafka -> browsers
# ---------------------------------------------------------------------------

def kafka_reader():
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"rideflow-web-{os.getpid()}",
                  "auto.offset.reset": "latest"})
    c.subscribe(["booking_scored", "zone_stats", "pipeline_metrics", "driver_location",
                 "demand_forecast", "reposition_hints"])
    while True:
        for m in c.consume(num_messages=5000, timeout=0.2):
            if m.error():
                continue
            topic = m.topic()
            if topic == "driver_location":
                # 4,500 pings/s: only open the ones for drivers on an app booking
                driver = m.key().decode() if m.key() else ""
                if driver in watched_drivers:
                    rider = watched_drivers[driver]
                    push(riders.get(rider, ()), {"type": "driver", "ping": json.loads(m.value())})
            elif topic == "booking_scored":
                b = json.loads(m.value())
                recent_bookings.append({k: b[k] for k in ("request_id", "vehicle_type", "status",
                                                          "pickup_eta_min", "trip_eta_min",
                                                          "fare_usd", "surge", "scoring_ms")})
                if b["rider_id"] in riders:
                    if b.get("driver_id"):
                        watched_drivers[b["driver_id"]] = b["rider_id"]
                    b["event_to_push_ms"] = round((time.time() - epoch(b["request_time"])) * 1000, 1)
                    push_latency_ms.append(b["event_to_push_ms"])
                    push(riders[b["rider_id"]], {"type": "booking", "booking": b})
                elif np.random.random() < 0.05:      # sample of simulated bookings for latency
                    lat = (time.time() - epoch(b["request_time"])) * 1000
                    if lat < 4000:                    # deliberately late events left out
                        push_latency_ms.append(lat)
            elif topic == "zone_stats":
                z = json.loads(m.value())
                for row in z["zones"]:
                    row["polygon"] = boundary(row["zone"])
                    row["name"] = zone_name(row["zone"])
                last_zones.update(z)
                push(ops_clients, {"type": "zones", **z})
            elif topic == "pipeline_metrics":
                ai_metrics.update(json.loads(m.value()))
            elif topic == "demand_forecast":
                f = json.loads(m.value())
                for row in f["zones"]:
                    row["polygon"] = boundary(row["zone"])
                    row["name"] = zone_name(row["zone"])
                last_forecast.update(f)
                push(ops_clients, {"type": "forecast", **f})
            elif topic == "reposition_hints":
                h = json.loads(m.value())
                for x in h["hints"]:
                    x["from_name"], x["to_name"] = zone_name(x["from_zone"]), zone_name(x["to_zone"])
                last_hints.update(h)
                push(ops_clients, {"type": "hints", **h})


def metrics_loop():
    """Every 2 s: events/s, consumer lag per service, latencies -> ops dashboards."""
    import redis
    from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
    from confluent_kafka.admin import AdminClient, OffsetSpec
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    groups = {"matching": ("rideflow-matching", "ride_request"),
              "ai": ("rideflow-ai", "ride_matched")}
    inputs = ["driver_location", "ride_request"]
    wanted = {TopicPartition(t, p): OffsetSpec.latest()
              for t in inputs + ["ride_matched"] for p in range(6)}
    prev, prev_t = None, None
    known_ends = {}
    while True:
        try:
            res = admin.list_offsets(wanted, request_timeout=5)
            for tp, f in res.items():
                try:
                    off = f.result().offset
                    if off >= 0:
                        known_ends[(tp.topic, tp.partition)] = off
                except Exception:                   # partition changing leader: keep last value
                    pass
            ends = dict(known_ends)
            now = time.time()
            total_in = sum(v for (t, _), v in ends.items() if t in inputs)
            m = {"time": now}
            if prev is not None:
                m["events_per_s"] = round((total_in - prev) / (now - prev_t), 1)
            prev, prev_t = total_in, now
            lag = {}
            for name, (group, topic) in groups.items():
                res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group)])
                tps = list(res.values())[0].result().topic_partitions
                lag[name] = sum(max(ends.get((tp.topic, tp.partition), 0) - tp.offset, 0)
                                for tp in tps if tp.offset >= 0)
            m["consumer_lag"] = sum(lag.values())
            m["lag_by_service"] = lag
            etl = r.hgetall("etl:stats")
            m["hot_store_age_s"] = round(now - float(etl["last_batch_at"]), 1) if etl else None
            m["idle_drivers"] = r.zcard("drivers:idle")
            m.update({k: ai_metrics.get(k) for k in ("scored_per_s", "scoring_p95_ms",
                      "event_to_score_p95_ms", "matched_share", "surge_zones")})
            lat = list(push_latency_ms)
            m["event_to_screen_p95_ms"] = round(float(np.percentile(lat, 95)), 1) if lat else None
            last_metrics.clear()
            last_metrics.update(m)
            push(ops_clients, {"type": "metrics", "metrics": m, "bookings": list(recent_bookings)})
        except Exception as e:                      # Kafka briefly away (e.g. broker killed)
            print("metrics:", e, flush=True)
            admin = AdminClient({"bootstrap.servers": BOOTSTRAP})   # fresh metadata
        time.sleep(2)


# ---------------------------------------------------------------------------
# HTTP + WebSocket endpoints
# ---------------------------------------------------------------------------

class Booking(BaseModel):
    rider_id: str
    pickup_lat: float
    pickup_lon: float
    drop_lat: float
    drop_lon: float
    vehicle_type: str = "standard"


@app.on_event("startup")
async def startup():
    global loop, producer
    loop = asyncio.get_running_loop()
    from confluent_kafka import Producer
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
    threading.Thread(target=kafka_reader, daemon=True).start()
    threading.Thread(target=metrics_loop, daemon=True).start()


@app.get("/")
def rider_page():
    return FileResponse(os.path.join(HERE, "web", "rider.html"))


@app.get("/ops")
def ops_page():
    return FileResponse(os.path.join(HERE, "web", "ops.html"))


@app.post("/api/book")
def book(b: Booking):
    """The rider app's booking becomes a normal ride_request event in Kafka."""
    if not b.rider_id.startswith("WEB-"):
        b.rider_id = "WEB-" + b.rider_id
    event = {"event_id": str(uuid.uuid4()), "request_id": str(uuid.uuid4()), "rider_id": b.rider_id,
             "pickup_lat": b.pickup_lat, "pickup_lon": b.pickup_lon,
             "drop_lat": b.drop_lat, "drop_lon": b.drop_lon,
             "vehicle_type": b.vehicle_type, "timestamp": now_iso()}
    producer.produce("ride_request", key=event["request_id"], value=json.dumps(event))
    producer.flush(5)
    return {"request_id": event["request_id"], "sent_at": event["timestamp"]}


@app.get("/api/metrics")
def metrics():
    return last_metrics


@app.websocket("/ws/rider/{rider_id}")
async def rider_socket(ws: WebSocket, rider_id: str):
    await ws.accept()
    q = asyncio.Queue()
    riders.setdefault(rider_id, set()).add(q)
    try:
        while True:
            await ws.send_text(await q.get())
    except WebSocketDisconnect:
        pass
    finally:
        riders[rider_id].discard(q)


@app.websocket("/ws/ops")
async def ops_socket(ws: WebSocket):
    await ws.accept()
    q = asyncio.Queue()
    ops_clients.add(q)
    if last_zones["zones"]:
        await ws.send_text(json.dumps({"type": "zones", **last_zones}))
    if last_forecast["zones"]:
        await ws.send_text(json.dumps({"type": "forecast", **last_forecast}))
    if last_hints["hints"]:
        await ws.send_text(json.dumps({"type": "hints", **last_hints}))
    try:
        while True:
            await ws.send_text(await q.get())
    except WebSocketDisconnect:
        pass
    finally:
        ops_clients.discard(q)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="RideFlow rider app + ops dashboard")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--bootstrap", default=BOOTSTRAP)
    a = p.parse_args()
    BOOTSTRAP = a.bootstrap
    print(f"rider app: http://localhost:{a.port}/   ops dashboard: http://localhost:{a.port}/ops")
    uvicorn.run(app, host="0.0.0.0", port=a.port, log_level="warning")
