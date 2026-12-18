"""
Stream real NYC taxi trips into Kafka, one row at a time.

Reads a TLC trip file (parquet) row by row and sends every trip to the Kafka topic
`taxi_trips` as JSON, waiting a little between rows so it looks like a live feed.

    python stream_trips.py "yellow_tripdata_2026-01.parquet"                 # 10 trips/s
    python stream_trips.py yellow.parquet --delay 0.001                     # ~1,000 trips/s
    python stream_trips.py yellow.parquet --speedup 60                      # real timing, 60x faster
    python stream_trips.py yellow.parquet --limit 20 --print                # just print, no Kafka

Each message looks like:
  {"trip_id": "yellow_tripdata_2026-01-000000001", "pickup_datetime": "2026-01-01T00:54:04",
   "dropoff_datetime": "2026-01-01T00:59:37", "passenger_count": 1.0, "trip_distance_km": 1.56,
   "pickup_zone_id": 239, "pickup_zone": "Upper West Side South", "pickup_lat": 40.7, ...,
   "fare_amount": 7.2, "total_amount": 15.86, ...}

The key is the pickup zone id, so all trips from one zone go to the same partition.
"""

import argparse
import csv
import json
import math
import os
import time
from datetime import datetime

import pyarrow.parquet as pq

TOPIC = "taxi_trips"
KM_PER_MILE = 1.609344


def load_zones(path):
    """zone id -> (name, borough, lat, lon) from nyc_zones.csv (if it is there)."""
    if not os.path.exists(path):
        return {}
    with open(path) as f:
        return {int(r["zone_id"]): (r["zone"], r["borough"], float(r["lat"]), float(r["lon"]))
                for r in csv.DictReader(f)}


def clean(value):
    """Make a parquet value JSON friendly."""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def to_message(row, trip_id, zones):
    msg = {"trip_id": trip_id}
    msg["pickup_datetime"] = clean(row.get("tpep_pickup_datetime") or row.get("lpep_pickup_datetime"))
    msg["dropoff_datetime"] = clean(row.get("tpep_dropoff_datetime") or row.get("lpep_dropoff_datetime"))
    if row.get("trip_distance") is not None:
        msg["trip_distance_km"] = round(row["trip_distance"] * KM_PER_MILE, 3)
    for side, col in (("pickup", "PULocationID"), ("dropoff", "DOLocationID")):
        zone_id = row.get(col)
        msg[f"{side}_zone_id"] = zone_id
        if zone_id in zones:
            name, borough, lat, lon = zones[zone_id]
            msg[f"{side}_zone"] = name
            msg[f"{side}_borough"] = borough
            msg[f"{side}_lat"] = lat
            msg[f"{side}_lon"] = lon
    # keep every other original column as it is (fares, tips, payment type ...)
    for k, v in row.items():
        if k not in ("tpep_pickup_datetime", "tpep_dropoff_datetime", "lpep_pickup_datetime",
                     "lpep_dropoff_datetime", "PULocationID", "DOLocationID"):
            msg[k] = clean(v)
    return msg


def make_producer(bootstrap, topic):
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    meta = admin.list_topics(timeout=30)
    if topic not in meta.topics:
        replicas = min(3, len(meta.brokers))
        admin.create_topics([NewTopic(topic, num_partitions=6, replication_factor=replicas)])[topic].result()
        print(f"created topic {topic}")
    return Producer({"bootstrap.servers": bootstrap, "acks": "all",
                     "enable.idempotence": True, "linger.ms": 20, "compression.type": "lz4"})


def main():
    p = argparse.ArgumentParser(description="Stream TLC taxi trips into Kafka row by row")
    p.add_argument("parquet", help="TLC trip file, e.g. yellow_tripdata_2026-01.parquet")
    p.add_argument("--topic", default=TOPIC)
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095"))
    p.add_argument("--delay", type=float, default=0.1, help="seconds to wait between rows (default 0.1)")
    p.add_argument("--speedup", type=float, help="follow the real pickup times, N times faster (ignores --delay)")
    p.add_argument("--start", type=int, default=0, help="skip this many rows first")
    p.add_argument("--limit", type=int, help="stop after this many rows")
    p.add_argument("--print", action="store_true", help="print rows instead of sending to Kafka")
    p.add_argument("--zones", default="nyc_zones.csv", help="zone locations file")
    a = p.parse_args()

    zones = load_zones(a.zones)
    producer = None if a.print else make_producer(a.bootstrap, a.topic)
    errors = []

    def on_delivery(err, msg):
        if err:
            errors.append(err)

    name = os.path.splitext(os.path.basename(a.parquet))[0].replace(" ", "_")
    file = pq.ParquetFile(a.parquet)
    total = file.metadata.num_rows
    print(f"streaming {total:,} rows from {a.parquet} -> "
          f"{'screen' if a.print else a.topic + ' @ ' + a.bootstrap}")

    sent = 0
    row_no = 0
    start = time.time()
    first_pickup = None
    next_send = time.time()
    try:
        for batch in file.iter_batches(batch_size=10_000):
            for row in batch.to_pylist():          # one trip at a time
                row_no += 1
                if row_no <= a.start:
                    continue
                if a.limit and sent >= a.limit:
                    raise StopIteration

                msg = to_message(row, f"{name}-{row_no:09d}", zones)

                # wait before sending this row
                if a.speedup and msg["pickup_datetime"]:
                    pickup = datetime.fromisoformat(msg["pickup_datetime"]).timestamp()
                    if first_pickup is None:
                        first_pickup = pickup
                    # rows are almost in time order; a row that is a bit early is sent right away
                    next_send = start + max(0.0, pickup - first_pickup) / a.speedup
                else:
                    next_send += a.delay
                wait = next_send - time.time()
                if wait > 0:
                    time.sleep(wait)

                value = json.dumps(msg)
                if producer is None:
                    print(value)
                else:
                    key = str(msg["pickup_zone_id"])
                    while True:
                        try:
                            producer.produce(a.topic, key=key, value=value, on_delivery=on_delivery)
                            break
                        except BufferError:
                            producer.poll(0.05)
                    producer.poll(0)
                sent += 1
                if sent % 1000 == 0 and producer is not None:
                    el = time.time() - start
                    print(f"{sent:,} trips sent ({sent / el:.0f}/s), row {row_no:,} of {total:,}")
    except (StopIteration, KeyboardInterrupt):
        pass
    finally:
        if producer is not None:
            producer.flush(30)
    el = max(time.time() - start, 1e-9)
    print(f"done: {sent:,} trips in {el:.1f} s ({sent / el:.0f}/s), errors: {len(errors)}")


if __name__ == "__main__":
    main()
