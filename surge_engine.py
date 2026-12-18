"""
RideFlow surge engine - a price multiplier per H3 zone, refreshed every 30 s.

    Redis windows from stream_etl.py          surge_engine.py             out
    win:idle:<end>      idle drivers / zone  -->  demand / supply  -->  Redis  zone:surge
    win:requests:<end>  requests / zone           per zone              Kafka  zone_surge
                        (1-minute windows)                              Kafka  zone_stats (every 10 s)

How the multiplier is worked out for one zone:
  demand  = requests in the last minute in the zone and its 6 neighbours
  supply  = idle drivers in the last minute in the zone and its 6 neighbours
  ratio   = demand / (supply + 5)   (areas with < 0.5% of city demand never surge)
  The simulator sends ~500 requests/s to prove scale, far more than a 13k-car fleet
  could serve, so every zone has ratio > 1. We therefore compare each zone with the
  city as a whole:  pressure = zone ratio / city ratio.
  surge   = 1.0 when pressure <= 1.2, else 1 + (pressure - 1), capped at 3.0x,
            and it moves at most 0.5 per refresh so prices do not jump around.

    python surge_engine.py
"""

import argparse
import json
import os
import time

import h3
import redis
from confluent_kafka import Producer

from topics import ensure_topics

REFRESH_S = 30
STATS_EVERY_S = 10
MAX_SURGE = 3.0
MAX_STEP = 0.5
SUPPLY_PRIOR = 5          # pretend every area has 5 more idle drivers
MIN_DEMAND_SHARE = 0.005  # area needs >= 0.5% of city demand to surge


def read_window(r):
    """Latest finished 1-minute window: (end, {zone: idle}, {zone: requests})."""
    end = r.get("win:latest")
    if not end:
        return None, {}, {}
    end = int(end)
    idle = {k.decode(): int(v) for k, v in r.hgetall(f"win:idle:{end}").items()}
    req = {k.decode(): int(v) for k, v in r.hgetall(f"win:requests:{end}").items()}
    return end, idle, req


def compute_surge(idle, requests, previous=None):
    """Return {zone: (surge, ratio, demand, supply)} for every zone with any activity."""
    previous = previous or {}
    city_ratio = sum(requests.values()) / max(sum(idle.values()), 1)
    min_demand = MIN_DEMAND_SHARE * sum(requests.values())
    out = {}
    for zone in set(idle) | set(requests):
        area = h3.grid_disk(zone, 1)
        demand = sum(requests.get(z, 0) for z in area)
        supply = sum(idle.get(z, 0) for z in area)
        if demand < min_demand:                  # a handful of requests is not a spike
            continue
        ratio = demand / (supply + SUPPLY_PRIOR)     # +prior: 2 drivers is not "no supply"
        pressure = ratio / city_ratio if city_ratio else 0
        target = 1.0 if pressure <= 1.2 else min(MAX_SURGE, 1 + (pressure - 1))
        old = previous.get(zone, 1.0)
        surge = max(old - MAX_STEP, min(old + MAX_STEP, target))   # smooth changes
        out[zone] = (round(surge, 1), round(ratio, 2), demand, supply)
    return out


def main():
    p = argparse.ArgumentParser(description="RideFlow surge engine")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095"))
    p.add_argument("--redis", default=os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    p.add_argument("--refresh", type=float, default=REFRESH_S)
    p.add_argument("--duration", type=float)
    a = p.parse_args()

    ensure_topics(a.bootstrap)
    r = redis.Redis.from_url(a.redis)
    producer = Producer({"bootstrap.servers": a.bootstrap, "acks": "all", "linger.ms": 5})
    surge = {}                  # zone -> (surge, ratio, demand, supply)
    last_surge = last_stats = 0.0
    start = time.time()
    print(f"surge engine ready: refresh every {a.refresh:.0f} s", flush=True)
    try:
        while a.duration is None or time.time() - start < a.duration:
            now = time.time()
            end, idle, req = read_window(r)
            if end and now - last_surge >= a.refresh:
                surge = compute_surge(idle, req, {z: v[0] for z, v in surge.items()})
                hot = {z: v[0] for z, v in surge.items() if v[0] > 1.0}
                pipe = r.pipeline()                 # replace the whole map at once
                pipe.delete("zone:surge")
                if hot:
                    pipe.hset("zone:surge", mapping=hot)
                pipe.set("zone:surge:updated", now)
                pipe.execute()
                producer.produce("zone_surge", value=json.dumps(
                    {"time": now, "window_end": end, "zones": [{"zone": z, "surge": s} for z, s in hot.items()]}))
                top = sorted(hot.items(), key=lambda kv: -kv[1])[:3]
                print(f"surge refreshed (window {time.strftime('%H:%M:%S', time.gmtime(end))} UTC): "
                      f"{len(hot)} zones above 1.0x, top {top}", flush=True)
                last_surge = now
            if end and now - last_stats >= STATS_EVERY_S:
                zones = [{"zone": z, "idle": idle.get(z, 0), "requests": req.get(z, 0),
                          "surge": surge.get(z, (1.0,))[0]} for z in set(idle) | set(req)]
                producer.produce("zone_stats", value=json.dumps(
                    {"time": now, "window_end": end, "zones": zones}))
                last_stats = now
            producer.poll(0)
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
