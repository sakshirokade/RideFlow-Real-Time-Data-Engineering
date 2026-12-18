"""
RideFlow matching service - nearest idle driver within 3 km, from the Redis hot store.

    ride_request (Kafka)  ->  matching_service  ->  ride_matched (Kafka)
                                   |
                         Redis GEO set "drivers:idle"
                         (kept fresh by stream_etl.py)

For every ride request:
  1. drop it if we already saw this request_id (duplicate event)          Redis SET NX
  2. look up idle drivers within 3 km of the pickup, nearest first          Redis GEOSEARCH
  3. hold the nearest one that nobody else holds                           Redis SET NX EX
  4. send request + driver (or "no_driver_nearby") to the topic ride_matched

Steps 2 and 3 run as one small Lua script inside Redis, so two matching workers can
never grab the same driver.

How long a driver is held:
  - real bookings from the rider app (rider_id "WEB-...")  30 minutes; the simulator
    then actually drives that car to the rider
  - simulated requests                                      --hold seconds (default 1).
    The simulator sends ~500 requests/s to show scale; it does not dispatch a car for
    each, so their hold is short and the driver soon counts as free again.

    python matching_service.py
    python matching_service.py --workers-group rideflow-matching   # run 2+ copies to scale
"""

import argparse
import json
import os
import time
from datetime import datetime, timezone

import h3
import redis
from confluent_kafka import Consumer, Producer

from topics import ensure_topics, safe_commit

H3_RES = 8
RADIUS_KM = 3.0
WEB_HOLD_S = 1800

# GEOSEARCH nearest idle drivers, then hold the first one that is free.
MATCH_LUA = """
local found = redis.call('GEOSEARCH', 'drivers:idle', 'FROMLONLAT', ARGV[1], ARGV[2],
                         'BYRADIUS', ARGV[3], 'km', 'ASC', 'COUNT', 10, 'WITHDIST', 'WITHCOORD')
for _, d in ipairs(found) do
  if redis.call('SET', 'hold:' .. d[1], ARGV[5], 'NX', 'EX', ARGV[4]) then
    return {d[1], d[2], d[3][1], d[3][2]}
  end
end
return false
"""


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def match_batch(r, script, requests, hold_s):
    """Match a batch of ride_request events. Returns the ride_matched events."""
    # 1. duplicates: first worker to SET the request id wins
    pipe = r.pipeline(transaction=False)
    for e in requests:
        pipe.set(f"seen:{e['request_id']}", 1, nx=True, ex=900)
    first_time = pipe.execute()
    fresh = [e for e, ok in zip(requests, first_time) if ok]

    # 2 + 3. nearest free idle driver, held atomically
    pipe = r.pipeline(transaction=False)
    for e in fresh:
        hold = WEB_HOLD_S if e["rider_id"].startswith("WEB-") else hold_s
        script(args=[e["pickup_lon"], e["pickup_lat"], RADIUS_KM, hold, e["request_id"]],
               client=pipe)
    found = pipe.execute()

    out = []
    stamp = now_iso()
    for e, d in zip(fresh, found):
        m = dict(e)
        m["pickup_zone"] = h3.latlng_to_cell(e["pickup_lat"], e["pickup_lon"], H3_RES)
        m["matched_at"] = stamp
        if d:
            driver = d[0].decode()
            m.update(driver_id=driver, driver_km=round(float(d[1]), 3),
                     driver_lon=float(d[2]), driver_lat=float(d[3]), status="matched")
            if e["rider_id"].startswith("WEB-"):
                r.zrem("drivers:idle", driver)     # this car is really taken
        else:
            m.update(driver_id=None, driver_km=None, driver_lat=None, driver_lon=None,
                     status="no_driver_nearby")
        out.append(m)
    return out, len(requests) - len(fresh)


def main():
    p = argparse.ArgumentParser(description="RideFlow matching service (Redis GEO)")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095"))
    p.add_argument("--redis", default=os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    p.add_argument("--hold", type=int, default=1, help="seconds a simulated match holds its driver")
    p.add_argument("--group", default="rideflow-matching")
    p.add_argument("--duration", type=float)
    a = p.parse_args()

    ensure_topics(a.bootstrap)
    r = redis.Redis.from_url(a.redis)
    script = r.register_script(MATCH_LUA)
    consumer = Consumer({"bootstrap.servers": a.bootstrap, "group.id": a.group,
                         "auto.offset.reset": "latest", "enable.auto.commit": False})
    consumer.subscribe(["ride_request"])
    producer = Producer({"bootstrap.servers": a.bootstrap, "acks": "all",
                         "enable.idempotence": True, "linger.ms": 5})
    print("matching service ready: ride_request -> Redis GEO (3 km) -> ride_matched", flush=True)

    total = {"requests": 0, "matched": 0, "no_driver": 0, "duplicates": 0}
    start = last = time.time()
    try:
        while a.duration is None or time.time() - start < a.duration:
            msgs = consumer.consume(num_messages=1000, timeout=0.05)
            requests = [json.loads(m.value()) for m in msgs if not m.error()]
            if requests:
                matched, dups = match_batch(r, script, requests, a.hold)
                for m in matched:
                    producer.produce("ride_matched", key=m["request_id"], value=json.dumps(m))
                producer.poll(0)
                producer.flush(5)                 # results safely in Kafka ...
                safe_commit(consumer)  # ... before we commit the input
                total["requests"] += len(requests)
                total["duplicates"] += dups
                total["matched"] += sum(m["status"] == "matched" for m in matched)
                total["no_driver"] += sum(m["status"] != "matched" for m in matched)
            if time.time() - last >= 5:
                r.hset("match:stats", mapping=total)
                share = total["matched"] / max(total["matched"] + total["no_driver"], 1)
                print(f"requests {total['requests']} | matched {share:.0%} | "
                      f"duplicates dropped {total['duplicates']} | idle in Redis {r.zcard('drivers:idle')}",
                      flush=True)
                last = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        consumer.close()


if __name__ == "__main__":
    main()
