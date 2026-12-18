"""
Build the batch reference data for RideFlow (New York City).

    python reference_data.py "yellow_tripdata_2026-01.parquet"
    python reference_data.py yellow.parquet --days 30 --trips-per-day 20000

Writes into the data/ folder:

  base_fares.csv        base fare, price per km and per minute, minimum fare for every
                        vehicle type. "standard" is learned from the real taxi fares
                        (a straight-line fit of fare ~ km + minutes); the others are
                        fixed multiples of it.
  trip_history.parquet  30 days of simulated RideFlow trips. Every trip copies a real TLC
                        trip (same weekday, time of day, pickup zone, drop zone, distance
                        and duration), then gets RideFlow fields: rider, driver, vehicle
                        type, H3 zones, fare, surge and status (8% cancelled).

The H3 resolution-8 zone map is nyc_h3_zones.csv (made by prepare_data.py --zones-from).
"""

import argparse
import os
from datetime import date, datetime, timedelta

import h3
import numpy as np
import pandas as pd
from faker import Faker

KM_PER_MILE = 1.609344
VEHICLE_TYPES = ["standard", "shared", "comfort", "xl", "black"]
VEHICLE_WEIGHTS = [0.50, 0.10, 0.18, 0.14, 0.08]   # same mix as simulator.py
PRICE_MULTIPLIER = {"standard": 1.0, "shared": 0.75, "comfort": 1.3, "xl": 1.6, "black": 2.2}


def load_trips(parquet_path):
    """Real TLC trips, cleaned the same way as prepare_data.py."""
    df = pd.read_parquet(parquet_path, columns=[
        "tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance",
        "PULocationID", "DOLocationID", "fare_amount", "RatecodeID"])
    df["minutes"] = (df.tpep_dropoff_datetime - df.tpep_pickup_datetime).dt.total_seconds() / 60
    df["km"] = df.trip_distance * KM_PER_MILE
    zones = pd.read_csv("nyc_zones.csv")
    city = set(zones[~zones.borough.isin(["EWR", "Unknown", "N/A"])].zone_id)
    month = df.tpep_pickup_datetime.dt.to_period("M").mode()[0]
    ok = ((df.tpep_pickup_datetime.dt.to_period("M") == month)
          & df.minutes.between(1, 180) & df.km.between(0.2, 100)
          & (df.km / (df.minutes / 60)).between(2, 110)
          & df.PULocationID.isin(city) & df.DOLocationID.isin(city))
    return df[ok].reset_index(drop=True), zones


def learn_base_fares(trips):
    """Fit fare = base + per_km * km + per_min * minutes on normal metered taxi trips."""
    t = trips[(trips.RatecodeID == 1) & trips.km.between(0.5, 30)
              & trips.minutes.between(2, 90) & trips.fare_amount.between(3, 200)]
    x = np.c_[np.ones(len(t)), t.km, t.minutes]
    base, per_km, per_min = np.linalg.lstsq(x, t.fare_amount.to_numpy(), rcond=None)[0]
    rows = []
    for v in VEHICLE_TYPES:
        m = PRICE_MULTIPLIER[v]
        rows.append({"vehicle_type": v, "base_fare": round(base * m, 2),
                     "per_km": round(per_km * m, 2), "per_min": round(per_min * m, 2),
                     "min_fare": round(max(5.0, 2.5 * base) * m, 2), "currency": "USD"})
    return pd.DataFrame(rows), len(t)


def build_history(trips, zones, fares, days, trips_per_day, end_day, seed=7):
    rng = np.random.default_rng(seed)
    fake = Faker("en_US")
    fake.seed_instance(seed)
    drivers = np.array([fake.bothify("DRV-NY-#######") for _ in range(13000)])
    riders = np.array([fake.bothify("RDR-########") for _ in range(200000)])

    trips = trips.assign(weekday=trips.tpep_pickup_datetime.dt.weekday,
                         time_of_day=trips.tpep_pickup_datetime - trips.tpep_pickup_datetime.dt.normalize())
    by_weekday = {d: g.index.to_numpy() for d, g in trips.groupby("weekday")}
    weekday_volume = trips.weekday.value_counts(normalize=True) * 7   # busy days get more trips

    # 1. Pick real trips day by day (same weekday as the simulated day).
    parts = []
    for i in range(days):
        day = end_day - timedelta(days=days - i)
        wd = day.weekday()
        n = int(trips_per_day * weekday_volume[wd])
        idx = rng.choice(by_weekday[wd], size=n)
        parts.append(pd.DataFrame({"src": idx, "day": pd.Timestamp(day)}))
    h = pd.concat(parts, ignore_index=True)
    src = trips.loc[h.src].reset_index(drop=True)
    n = len(h)

    # 2. Times: the real time of day on the simulated date; riders wait 1-12 min for pickup.
    pickup = h.day + src.time_of_day
    wait_min = np.clip(rng.gamma(2.0, 2.2, n), 1, 12)
    requested = pickup - pd.to_timedelta(wait_min, unit="m")
    dropoff = pickup + pd.to_timedelta(src.minutes.to_numpy(), unit="m")

    # 3. Places: a point inside the real pickup / drop zone, and its H3 res-8 cell.
    z = zones.set_index("zone_id")

    def points(zone_ids):
        zz = z.loc[zone_ids]
        r = zz.radius_km.to_numpy() / 2
        lat = zz.lat.to_numpy() + rng.normal(0, 1, n) * r / 111.0
        lon = zz.lon.to_numpy() + rng.normal(0, 1, n) * r / (111.0 * np.cos(np.radians(40.75)))
        cells = [h3.latlng_to_cell(a, b, 8) for a, b in zip(lat, lon)]
        return lat.round(6), lon.round(6), cells

    p_lat, p_lon, p_cell = points(src.PULocationID)
    d_lat, d_lon, d_cell = points(src.DOLocationID)

    # 4. RideFlow fields: vehicle, surge (busier at rush hour), fare, status.
    vehicle = rng.choice(VEHICLE_TYPES, size=n, p=VEHICLE_WEIGHTS)
    hour = pickup.dt.hour.to_numpy()
    rush = np.isin(hour, [7, 8, 9, 16, 17, 18, 19])
    surge = np.where(rng.random(n) < np.where(rush, 0.30, 0.08),
                     np.round(rng.uniform(1.1, 2.0, n), 1), 1.0)
    f = fares.set_index("vehicle_type").loc[vehicle]
    fare = (f.base_fare.to_numpy() + f.per_km.to_numpy() * src.km.to_numpy()
            + f.per_min.to_numpy() * src.minutes.to_numpy()) * surge
    fare = np.maximum(fare, f.min_fare.to_numpy()).round(2)
    status = rng.choice(["completed", "cancelled_by_rider", "cancelled_by_driver"], size=n,
                        p=[0.92, 0.05, 0.03])
    done = status == "completed"

    history = pd.DataFrame({
        "trip_id": [f"TRP-{i:08d}" for i in range(1, n + 1)],
        "request_id": [str(u) for u in (fake.uuid4() for _ in range(n))],
        "rider_id": riders[rng.integers(0, len(riders), n)],
        "driver_id": drivers[rng.integers(0, len(drivers), n)],
        "vehicle_type": vehicle,
        "status": status,
        "requested_at": requested,
        "pickup_at": pickup.where(done),
        "dropoff_at": dropoff.where(done),
        "pickup_lat": p_lat, "pickup_lon": p_lon, "pickup_h3": p_cell,
        "pickup_zone_id": src.PULocationID.to_numpy(),
        "drop_lat": d_lat, "drop_lon": d_lon, "drop_h3": d_cell,
        "drop_zone_id": src.DOLocationID.to_numpy(),
        "distance_km": src.km.round(3).to_numpy(),
        "duration_min": src.minutes.round(2).to_numpy(),
        "surge_multiplier": surge,
        "fare_usd": np.where(done, fare, np.nan),
    })
    history.loc[~done, ["distance_km", "duration_min"]] = np.nan
    return history.sort_values("requested_at").reset_index(drop=True)


def main():
    p = argparse.ArgumentParser(description="Build RideFlow batch reference data")
    p.add_argument("parquet", help="a TLC yellow_tripdata_YYYY-MM.parquet file")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--trips-per-day", type=int, default=20000)
    p.add_argument("--end", default=date.today().isoformat(), help="last day (exclusive), YYYY-MM-DD")
    p.add_argument("--out", default="data")
    a = p.parse_args()

    os.makedirs(a.out, exist_ok=True)
    trips, zones = load_trips(a.parquet)
    print(f"{len(trips):,} clean real trips loaded")

    fares, n_fit = learn_base_fares(trips)
    fares.to_csv(os.path.join(a.out, "base_fares.csv"), index=False)
    print(f"base fares learned from {n_fit:,} metered trips:\n{fares.to_string(index=False)}")

    end_day = datetime.fromisoformat(a.end).date()
    history = build_history(trips, zones, fares, a.days, a.trips_per_day, end_day)
    out = os.path.join(a.out, "trip_history.parquet")
    for c in ("requested_at", "pickup_at", "dropoff_at"):     # Spark reads microseconds
        history[c] = history[c].astype("datetime64[us]")
    history.to_parquet(out, index=False)
    print(f"wrote {out}: {len(history):,} trips from {history.requested_at.min()} "
          f"to {history.requested_at.max()}, {(history.status != 'completed').mean():.1%} cancelled")


if __name__ == "__main__":
    main()
