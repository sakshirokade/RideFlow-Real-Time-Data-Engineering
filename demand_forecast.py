"""
RideFlow demand forecast (AI, batch) + driver repositioning hints (stretch goal).

Two parts:

  python demand_forecast.py train
      Learns the shape of demand from the 30-day trip history (data/trip_history.parquet,
      built from your TLC file by reference_data.py): how many requests each H3 zone gets
      in each 30-minute slot of each weekday. Model: gradient-boosted trees with a Poisson
      loss. Saves models/demand_model.joblib and prints how well it does on held-out days.

  python demand_forecast.py run
      Every 60 s, in one batch for all zones:
        1. counts live ride_request events per zone (last 30 min and last 10 min)
        2. forecast next 30 min = live level x growth
              live level = half last-30-min count + half (last-10-min count x 3)
                           (so a sudden flood, like a match ending, shows up fast)
              growth     = model(next slot) / model(this slot), kept between 0.5 and 2
        3. sends the forecast per zone to Kafka `demand_forecast` and Redis `forecast:zone`
        4. repositioning hints for the next 15 min: zones where forecast demand will be
           much higher than their share of idle drivers get idle drivers from zones up to
           2 rings away that have more than they need. The actual nearest idle drivers are
           picked from Redis, and each hint names them -> Kafka `reposition_hints`.
"""

import argparse
import json
import os
import sys
import time
from collections import Counter, deque
from datetime import datetime
from zoneinfo import ZoneInfo

os.environ.setdefault("OMP_NUM_THREADS", "1")

import h3
import joblib
import numpy as np
import pandas as pd

H3_RES = 8
SLOT_MIN = 30
NEW_YORK = ZoneInfo("America/New_York")
FEATURES = ["lat", "lon", "slot", "weekday"]


def cell_center(cell):
    return h3.cell_to_latlng(cell)


def features(cells, slot, weekday):
    pts = np.array([cell_center(c) for c in cells]) if len(cells) else np.zeros((0, 2))
    return pd.DataFrame({"lat": pts[:, 0], "lon": pts[:, 1],
                         "slot": np.broadcast_to(slot, len(cells)).astype(int),
                         "weekday": np.broadcast_to(weekday, len(cells)).astype(int)})[FEATURES]


# ---------------------------------------------------------------------------
# training
# ---------------------------------------------------------------------------

def train(history="data/trip_history.parquet", out="models/demand_model.joblib"):
    from sklearn.ensemble import HistGradientBoostingRegressor

    t = pd.read_parquet(history, columns=["requested_at", "pickup_h3"])
    t["date"] = t.requested_at.dt.date
    t["slot"] = t.requested_at.dt.hour * 2 + t.requested_at.dt.minute // SLOT_MIN
    counts = t.groupby(["pickup_h3", "date", "slot"]).size()

    # keep zones with real activity, and add the zero slots (no trips is data too)
    busy = counts.groupby(level=0).sum()
    cells = busy[busy >= 30].index
    dates = sorted(t.date.unique())
    grid = pd.MultiIndex.from_product([cells, dates, range(48)], names=["pickup_h3", "date", "slot"])
    df = counts.reindex(grid, fill_value=0).rename("n").reset_index()
    centers = {c: cell_center(c) for c in cells}
    df["lat"] = df.pickup_h3.map(lambda c: centers[c][0])
    df["lon"] = df.pickup_h3.map(lambda c: centers[c][1])
    df["weekday"] = pd.to_datetime(df.date).dt.weekday

    test_days = set(dates[-6:])                       # last 6 days held out
    test = df.date.isin(test_days)
    model = HistGradientBoostingRegressor(loss="poisson", max_iter=300, learning_rate=0.1,
                                          max_leaf_nodes=63, random_state=0)
    model.fit(df.loc[~test, FEATURES], df.loc[~test, "n"])

    # How good is it? Forecast next 30 min per zone on held-out days, two ways.
    d = df[test].sort_values(["pickup_h3", "date", "slot"]).copy()
    d["pred"] = model.predict(d[FEATURES])
    g = d.groupby(["pickup_h3", "date"])
    d["next_n"] = g.n.shift(-1)
    d["next_pred"] = g.pred.shift(-1)
    d = d.dropna(subset=["next_n"])
    growth = np.clip(d.next_pred / d.pred.clip(lower=0.05), 0.5, 2.0)
    blend = 0.5 * d.n + 0.5 * d.pred           # history is sparse per zone: lean on the model
    ours = blend * growth
    naive = d.n                                 # "next 30 min = last 30 min"
    mae_ours = float(np.mean(np.abs(ours - d.next_n)))
    mae_naive = float(np.mean(np.abs(naive - d.next_n)))
    city = d.groupby(["date", "slot"]).agg(actual=("next_n", "sum"), ours=("n", "size"))
    city["ours"] = (ours.groupby([d.date, d.slot]).sum()).values
    city_mape = float(np.mean(np.abs(city.ours - city.actual) / city.actual.clip(lower=1)))
    metrics = {"zones": int(len(cells)), "train_rows": int((~test).sum()),
               "test_days": [str(x) for x in sorted(test_days)],
               "zone_mae_ours": round(mae_ours, 3), "zone_mae_naive_last_30min": round(mae_naive, 3),
               "city_total_mape": round(city_mape, 3)}
    os.makedirs(os.path.dirname(out), exist_ok=True)
    joblib.dump({"model": model, "features": FEATURES, "metrics": metrics}, out)
    with open(out.replace(".joblib", "_metrics.json"), "w") as f:
        json.dump(metrics, f, indent=2)
    print(json.dumps(metrics, indent=2))
    return metrics


# ---------------------------------------------------------------------------
# live forecast + hints
# ---------------------------------------------------------------------------

class Forecaster:
    """Counts live requests per zone per minute; forecasts and plans hints. No Kafka."""

    def __init__(self, model_path="models/demand_model.joblib"):
        self.model = joblib.load(model_path)["model"]
        self.minutes = deque()        # (minute, Counter of zone -> requests)
        self.seen = set()

    def add(self, e):
        if e["request_id"] in self.seen:
            return
        self.seen.add(e["request_id"])
        if len(self.seen) > 500_000:
            self.seen.clear()
        minute = int(time.time() // 60)
        if not self.minutes or self.minutes[-1][0] != minute:
            self.minutes.append((minute, Counter()))
            while self.minutes and self.minutes[0][0] <= minute - 30:
                self.minutes.popleft()
        self.minutes[-1][1][h3.latlng_to_cell(e["pickup_lat"], e["pickup_lon"], H3_RES)] += 1

    def counts(self, last_min, now):
        """Requests per zone over the last `last_min` full minutes, scaled up if we have less."""
        current = int(now // 60)
        done = [c for m, c in self.minutes if current - last_min <= m < current]
        total = Counter()
        for c in done:
            total.update(c)
        scale = last_min / max(len(done), 1)
        return {z: n * scale for z, n in total.items()}, len(done)

    def forecast(self, now=None):
        now = now or time.time()
        last30, have = self.counts(30, now)
        last10, _ = self.counts(10, now)
        if not last30:
            return []
        ny = datetime.fromtimestamp(now, tz=NEW_YORK)
        slot = ny.hour * 2 + ny.minute // SLOT_MIN
        cells = list(last30)
        this = self.model.predict(features(cells, slot, ny.weekday()))
        nxt_slot, nxt_day = (slot + 1) % 48, (ny.weekday() + (slot == 47)) % 7
        nxt = self.model.predict(features(cells, nxt_slot, nxt_day))
        growth = np.clip(nxt / np.maximum(this, 0.05), 0.5, 2.0)
        rows = []
        for c, g in zip(cells, growth):
            level = 0.5 * last30[c] + 0.5 * last10.get(c, 0) * 3
            rows.append({"zone": c, "last_30min": round(last30[c]), "last_10min": round(last10.get(c, 0)),
                         "growth": round(float(g), 2), "forecast_30min": round(level * g)})
        return rows

    @staticmethod
    def hints(rows, idle, max_hints=15):
        """rows: forecast rows. idle: {zone: idle drivers}. Where should idle drivers go?"""
        demand = {r["zone"]: r["forecast_30min"] / 2 for r in rows}       # next 15 min
        total_d, total_i = sum(demand.values()), sum(idle.values())
        if not total_d or not total_i:
            return []
        # each zone "deserves" idle drivers in proportion to its coming demand
        target = {z: total_i * d / total_d for z, d in demand.items()}
        need = {z: target[z] - idle.get(z, 0) for z in demand}
        spare = {z: idle[z] - target.get(z, 0) for z in idle}
        out = []
        for z, missing in sorted(need.items(), key=lambda kv: -kv[1]):
            if missing < 3 or len(out) >= max_hints:
                break
            for s in sorted(h3.grid_disk(z, 2), key=lambda c: -spare.get(c, 0)):
                give = int(min(missing, spare.get(s, 0) // 2))
                if s == z or give < 2:
                    continue
                spare[s] -= give
                missing -= give
                (fl, fo), (tl, to) = cell_center(s), cell_center(z)
                out.append({"from_zone": s, "to_zone": z, "drivers": give,
                            "from_lat": round(fl, 5), "from_lon": round(fo, 5),
                            "to_lat": round(tl, 5), "to_lon": round(to, 5),
                            "reason": f"~{round(demand[z])} requests next 15 min, {idle.get(z, 0)} idle now"})
                if missing < 2:
                    break
        return out


def run(a):
    import redis
    from confluent_kafka import Consumer, Producer
    from topics import ensure_topics

    ensure_topics(a.bootstrap)
    r = redis.Redis.from_url(a.redis, decode_responses=True)
    consumer = Consumer({"bootstrap.servers": a.bootstrap, "group.id": "rideflow-forecast",
                         "auto.offset.reset": "latest"})
    consumer.subscribe(["ride_request"])
    producer = Producer({"bootstrap.servers": a.bootstrap, "acks": "all", "linger.ms": 5})
    f = Forecaster(a.model)
    print(f"demand forecast ready: batch every {a.every:.0f} s", flush=True)
    start = time.time()
    last = start
    try:
        while a.duration is None or time.time() - start < a.duration:
            for m in consumer.consume(num_messages=2000, timeout=0.2):
                if not m.error():
                    f.add(json.loads(m.value()))
            now = time.time()
            if now - last < a.every:
                continue
            last = now
            t0 = time.time()
            rows = f.forecast(now)
            if not rows:
                continue
            end = r.get("win:latest")
            idle = {k: int(v) for k, v in r.hgetall(f"win:idle:{end}").items()} if end else {}
            hints = f.hints(rows, idle)
            # name the actual idle drivers nearest each "from" zone
            for h in hints:
                near = r.geosearch("drivers:idle", longitude=h["from_lon"], latitude=h["from_lat"],
                                   radius=1, unit="km", sort="ASC", count=h["drivers"])
                h["driver_ids"] = near
            pipe = r.pipeline()
            pipe.delete("forecast:zone")
            pipe.hset("forecast:zone", mapping={x["zone"]: x["forecast_30min"] for x in rows})
            pipe.execute()
            producer.produce("demand_forecast", value=json.dumps(
                {"time": now, "horizon_min": 30, "zones": rows}))
            producer.produce("reposition_hints", value=json.dumps({"time": now, "hints": hints}))
            producer.flush(5)
            top = sorted(rows, key=lambda x: -x["forecast_30min"])[:3]
            print(f"forecast {len(rows)} zones in {(time.time() - t0) * 1000:.0f} ms | "
                  f"city next 30 min {sum(x['forecast_30min'] for x in rows):,} | "
                  f"top {[(x['zone'], x['forecast_30min']) for x in top]} | hints {len(hints)}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


def main():
    p = argparse.ArgumentParser(description="RideFlow demand forecast + repositioning hints")
    p.add_argument("mode", choices=["train", "run"])
    p.add_argument("--history", default="data/trip_history.parquet")
    p.add_argument("--model", default="models/demand_model.joblib")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095"))
    p.add_argument("--redis", default=os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    p.add_argument("--every", type=float, default=60)
    p.add_argument("--duration", type=float)
    a = p.parse_args()
    if a.mode == "train":
        train(a.history, a.model)
    else:
        run(a)


if __name__ == "__main__":
    main()
