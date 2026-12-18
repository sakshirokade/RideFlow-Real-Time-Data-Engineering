"""
Train the RideFlow ETA model on real NYC taxi trips.

    python train_eta.py "yellow_tripdata_2026-01.parquet"

One model answers "how many minutes from point A to point B, starting now?". The live
service uses it twice for every booking:
  * pickup ETA : from the matched driver's position to the rider
  * trip ETA   : from the pickup to the drop point

To keep ETAs honest it gives two numbers: a typical time (median, p50) and a
"almost surely by" time (p90). Riders see e.g. "8-11 min".

Features (all available live): pickup lat/lon, drop lat/lon, straight-line distance,
hour of day, day of week. TLC trips only say which taxi zone a trip started and ended
in, so each training trip gets a random point inside its zones - the same kind of
exact point the live service sees.

Writes models/eta_model.joblib and prints how good the model is on trips it never saw.
"""

import argparse
import json
import math
import os
import time

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

KM_PER_MILE = 1.609344
FEATURES = ["pickup_lat", "pickup_lon", "drop_lat", "drop_lon", "distance_km", "hour", "weekday"]


def straight_km(lat1, lon1, lat2, lon2):
    """Same flat-earth distance the simulator and the live service use."""
    dy = (lat2 - lat1) * 111.0
    dx = (lon2 - lon1) * 111.0 * math.cos(math.radians(40.75))
    return np.hypot(dx, dy)


def make_features(pickup_lat, pickup_lon, drop_lat, drop_lon, hour, weekday):
    """Feature table in the exact column order the model was trained with."""
    return pd.DataFrame({
        "pickup_lat": pickup_lat, "pickup_lon": pickup_lon,
        "drop_lat": drop_lat, "drop_lon": drop_lon,
        "distance_km": straight_km(np.asarray(pickup_lat), np.asarray(pickup_lon),
                                   np.asarray(drop_lat), np.asarray(drop_lon)),
        "hour": hour, "weekday": weekday,
    })[FEATURES]


def load_training_data(parquet_path, max_rows, seed=1):
    rng = np.random.default_rng(seed)
    df = pd.read_parquet(parquet_path, columns=[
        "tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance", "PULocationID", "DOLocationID"])
    df["minutes"] = (df.tpep_dropoff_datetime - df.tpep_pickup_datetime).dt.total_seconds() / 60
    km = df.trip_distance * KM_PER_MILE
    zones = pd.read_csv("nyc_zones.csv").set_index("zone_id")
    city = set(zones[~zones.borough.isin(["EWR", "Unknown", "N/A"])].index)
    ok = (df.minutes.between(1, 180) & km.between(0.2, 100) & (km / (df.minutes / 60)).between(2, 110)
          & df.PULocationID.isin(city) & df.DOLocationID.isin(city))
    df = df[ok]
    if len(df) > max_rows:
        df = df.sample(max_rows, random_state=seed)

    def point_in(zone_ids):
        z = zones.loc[zone_ids]
        r = z.radius_km.to_numpy() / 2
        lat = z.lat.to_numpy() + rng.normal(0, 1, len(z)) * r / 111.0
        lon = z.lon.to_numpy() + rng.normal(0, 1, len(z)) * r / (111.0 * math.cos(math.radians(40.75)))
        return lat, lon

    p_lat, p_lon = point_in(df.PULocationID)
    d_lat, d_lon = point_in(df.DOLocationID)
    x = make_features(p_lat, p_lon, d_lat, d_lon,
                      df.tpep_pickup_datetime.dt.hour.to_numpy(), df.tpep_pickup_datetime.dt.weekday.to_numpy())
    return x, df.minutes.to_numpy(), df.tpep_pickup_datetime.dt.day.to_numpy()


def main():
    p = argparse.ArgumentParser(description="Train the RideFlow ETA model on TLC trips")
    p.add_argument("parquet")
    p.add_argument("--rows", type=int, default=1_000_000, help="trips to use (default 1,000,000)")
    p.add_argument("--out", default="models/eta_model.joblib")
    a = p.parse_args()

    x, y, day = load_training_data(a.parquet, a.rows)
    # Hold out whole days (5th, 10th, 15th, ...) for testing: an honest check on days the
    # model has never seen, spread over the month (late January 2026 had a snowstorm week
    # where traffic was ~20% slower; holding out only that week would test the weather).
    test = day % 5 == 0
    train = ~test
    print(f"{train.sum():,} training trips, {test.sum():,} test trips")

    models = {}
    for name, q in (("p50", 0.5), ("p90", 0.9)):
        t = time.time()
        m = HistGradientBoostingRegressor(loss="quantile", quantile=q, max_iter=300,
                                          learning_rate=0.1, max_leaf_nodes=63, random_state=1)
        m.fit(x[train], y[train])
        models[name] = m
        print(f"trained {name} model in {time.time() - t:.0f} s")

    p50 = models["p50"].predict(x[test])
    p90 = models["p90"].predict(x[test])
    actual = y[test]
    # Simple baseline to beat: distance / typical speed for that hour
    speed = pd.Series(x[train].distance_km.to_numpy() / (y[train] / 60)).groupby(x[train].hour.to_numpy()).median()
    baseline = x[test].distance_km.to_numpy() / speed.loc[x[test].hour.to_numpy()].to_numpy() * 60

    metrics = {
        "test_trips": int(test.sum()),
        "mae_min": round(float(np.mean(np.abs(p50 - actual))), 2),
        "baseline_mae_min": round(float(np.mean(np.abs(baseline - actual))), 2),
        "median_abs_error_min": round(float(np.median(np.abs(p50 - actual))), 2),
        "within_p90_share": round(float(np.mean(actual <= p90)), 3),
        "late_vs_p50_share": round(float(np.mean(actual > p50)), 3),
    }
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    joblib.dump({"p50": models["p50"], "p90": models["p90"], "features": FEATURES,
                 "metrics": metrics, "source": os.path.basename(a.parquet)}, a.out)
    with open(os.path.splitext(a.out)[0] + "_metrics.json", "w") as f:
        json.dump(metrics, f, indent=2)
    print(json.dumps(metrics, indent=2))
    print(f"saved {a.out}")


if __name__ == "__main__":
    main()
