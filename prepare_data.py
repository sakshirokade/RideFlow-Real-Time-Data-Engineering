"""
Turn the real NYC TLC trip records into the small file the simulator uses.

    python prepare_data.py "yellow_tripdata_2026-01.parquet"

Reads one month of yellow-taxi trips (https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page),
cleans them, and writes nyc_profile.json with:

  * how busy each taxi zone is (pickups)           -> where ride requests start
  * where trips from each zone go (top 25 zones)  -> where ride requests end
  * average trip speed for each hour of the day   -> how fast simulated drivers drive
  * trips per hour of the day                     -> demand curve (for later steps)
  * trip distance / duration summary              -> sanity numbers for the README

Zone locations come from nyc_zones.csv (centre point of each of the 263 TLC taxi zones).
To rebuild that file, and nyc_h3_zones.csv (the H3 resolution-8 zone map), from the
TLC taxi zone shapes (GeoJSON in WGS84):
    python prepare_data.py --zones-from taxi_zones.geojson
"""

import argparse
import csv
import json
import math

KM_PER_MILE = 1.609344


def load_zones(path="nyc_zones.csv"):
    with open(path) as f:
        return {int(r["zone_id"]): r for r in csv.DictReader(f)}


def zones_from_geojson(geojson_path, out_path="nyc_zones.csv"):
    """Centre point and rough radius of every TLC taxi zone."""
    data = json.load(open(geojson_path))
    rows = []
    for feat in data["features"]:
        p = feat["properties"]
        geom = feat["geometry"]
        polygons = geom["coordinates"] if geom["type"] == "MultiPolygon" else [geom["coordinates"]]
        # Use the biggest piece of the zone (some zones include small islands).
        best = None
        for poly in polygons:
            ring = poly[0]
            a = cx = cy = 0.0
            for (x1, y1), (x2, y2) in zip(ring, ring[1:]):
                cross = x1 * y2 - x2 * y1
                a += cross
                cx += (x1 + x2) * cross
                cy += (y1 + y2) * cross
            if a == 0:
                continue
            a /= 2
            if best is None or abs(a) > abs(best[0]):
                best = (a, cx / (6 * a), cy / (6 * a))
        area_deg2, lon, lat = best
        area_km2 = abs(area_deg2) * 111.0 * 111.0 * math.cos(math.radians(lat))
        rows.append({"zone_id": int(p.get("location_id") or p.get("LocationID")),
                     "borough": p["borough"], "zone": p["zone"],
                     "lat": round(lat, 6), "lon": round(lon, 6),
                     "radius_km": round(math.sqrt(area_km2 / math.pi), 3)})
    rows.sort(key=lambda r: r["zone_id"])
    with open(out_path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {out_path} with {len(rows)} zones")

    # H3 resolution 8 zone map: every res-8 cell inside a taxi zone -> that zone.
    import h3
    cells = []
    for feat in data["features"]:
        p = feat["properties"]
        if p["borough"] in ("EWR", "Unknown", "N/A"):
            continue
        geom = feat["geometry"]
        polygons = geom["coordinates"] if geom["type"] == "MultiPolygon" else [geom["coordinates"]]
        for poly in polygons:
            shape = h3.LatLngPoly([(y, x) for x, y in poly[0]], *[[(y, x) for x, y in r] for r in poly[1:]])
            for cell in h3.polygon_to_cells(shape, 8):
                lat, lon = h3.cell_to_latlng(cell)
                cells.append((cell, int(p.get("location_id") or p.get("LocationID")),
                              p["borough"], p["zone"], round(lat, 6), round(lon, 6)))
    with open("nyc_h3_zones.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["h3_cell", "zone_id", "borough", "zone", "lat", "lon"])
        w.writerows(sorted(set(cells)))
    print(f"wrote nyc_h3_zones.csv with {len(set(cells))} H3 res-8 cells")


def build_profile(parquet_path, out_path="nyc_profile.json"):
    import pandas as pd

    zones = load_zones()
    df = pd.read_parquet(parquet_path, columns=[
        "tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance",
        "PULocationID", "DOLocationID"])
    raw = len(df)

    # --- clean -----------------------------------------------------------
    df["minutes"] = (df.tpep_dropoff_datetime - df.tpep_pickup_datetime).dt.total_seconds() / 60
    df["km"] = df.trip_distance * KM_PER_MILE
    df["kmph"] = df.km / (df.minutes / 60)
    month = df.tpep_pickup_datetime.dt.to_period("M").mode()[0]
    known = set(zones)  # 264/265 are "unknown" in TLC data
    ok = (
        (df.tpep_pickup_datetime.dt.to_period("M") == month)
        & df.minutes.between(1, 180)
        & df.km.between(0.2, 100)
        & df.kmph.between(2, 110)
        & df.PULocationID.isin(known) & df.DOLocationID.isin(known)
    )
    df = df[ok]
    print(f"{raw:,} trips read, {len(df):,} kept after cleaning ({len(df) / raw:.1%})")

    # --- where trips start and end ---------------------------------------
    pickups = df.PULocationID.value_counts()
    od = df.groupby(["PULocationID", "DOLocationID"]).size()
    destinations = {}
    for pu, group in od.groupby(level=0):
        top = group.droplevel(0).nlargest(25)
        destinations[str(pu)] = {str(k): int(v) for k, v in top.items()}

    # --- when and how fast -------------------------------------------------
    hour = df.tpep_pickup_datetime.dt.hour
    trips_by_hour = hour.value_counts().sort_index()
    speed_by_hour = df.groupby(hour).kmph.median()

    profile = {
        "source": f"NYC TLC yellow taxi trips {month} ({len(df):,} cleaned trips)",
        "pickups_by_zone": {str(k): int(v) for k, v in pickups.items()},
        "destinations_by_zone": destinations,
        "trips_by_hour": [int(trips_by_hour.get(h, 0)) for h in range(24)],
        "median_speed_kmph_by_hour": [round(float(speed_by_hour.get(h, 18)), 1) for h in range(24)],
        "trip_km": {q: round(float(df.km.quantile(p)), 2)
                    for q, p in (("p10", .1), ("p50", .5), ("p90", .9))},
        "trip_minutes": {q: round(float(df.minutes.quantile(p)), 1)
                         for q, p in (("p10", .1), ("p50", .5), ("p90", .9))},
    }
    with open(out_path, "w") as f:
        json.dump(profile, f)

    top5 = ", ".join(f"{zones[z]['zone']} ({n / len(df):.1%})" for z, n in pickups.head(5).items())
    print(f"busiest pickup zones: {top5}")
    print(f"median trip {profile['trip_km']['p50']} km / {profile['trip_minutes']['p50']} min")
    print("median speed by hour (km/h):", profile["median_speed_kmph_by_hour"])
    print(f"wrote {out_path}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Build nyc_profile.json from TLC trip records")
    p.add_argument("parquet", nargs="?", help="a TLC yellow_tripdata_YYYY-MM.parquet file")
    p.add_argument("--zones-from", help="rebuild nyc_zones.csv from taxi zone GeoJSON")
    a = p.parse_args()
    if a.zones_from:
        zones_from_geojson(a.zones_from)
    if a.parquet:
        build_profile(a.parquet)
    if not (a.parquet or a.zones_from):
        p.print_help()
