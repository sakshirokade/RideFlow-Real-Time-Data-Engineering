"""
RideFlow Stream ETL - Spark Structured Streaming.

    python stream_etl.py                    # Kafka localhost:9092, Redis localhost:6379

Reads driver_location, ride_request and booking_scored from Kafka and runs three jobs:

  1. Hot store (every 1 s)
       every GPS ping -> H3 res-8 zone; the newest ping of each driver goes to Redis:
         GEO set  drivers:idle          idle drivers, for "nearest driver within 3 km"
         hash     driver:<id>           lat, lon, status, zone, event time
       Late and duplicate pings are ignored (an older event time never overwrites a newer one).

  2. Zone windows (every 5 s)
       1-minute windows sliding every 10 s, on EVENT time with a 90 s watermark, after
       dropping duplicate event_ids:
         idle drivers per zone   (distinct idle driver ids)
         open requests per zone  (distinct request ids)
       Written to Redis hashes win:idle:<window end> and win:requests:<window end>,
       and the newest complete window end to win:latest.

  3. Bronze lake (every 30 s)
       all three streams as Parquet in lake/bronze/<topic>/date=YYYY-MM-DD/ (for Batch ETL)
"""

import argparse
import os
import time

import h3
import pandas as pd
import redis

from topics import ensure_topics
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

H3_RES = 8

DRIVER_SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("driver_id", StringType()),
    StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("speed_kmph", DoubleType()), StructField("status", StringType()),
    StructField("timestamp", StringType()),
])
REQUEST_SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("request_id", StringType()),
    StructField("rider_id", StringType()),
    StructField("pickup_lat", DoubleType()), StructField("pickup_lon", DoubleType()),
    StructField("drop_lat", DoubleType()), StructField("drop_lon", DoubleType()),
    StructField("vehicle_type", StringType()), StructField("timestamp", StringType()),
])
BOOKING_SCHEMA = StructType([
    StructField("request_id", StringType()), StructField("rider_id", StringType()),
    StructField("vehicle_type", StringType()), StructField("pickup_zone", StringType()),
    StructField("drop_lat", DoubleType()), StructField("drop_lon", DoubleType()),
    StructField("driver_id", StringType()), StructField("driver_km", DoubleType()),
    StructField("pickup_eta_min", DoubleType()), StructField("trip_eta_min", DoubleType()),
    StructField("trip_km", DoubleType()), StructField("surge", DoubleType()),
    StructField("fare_usd", DoubleType()), StructField("status", StringType()),
    StructField("request_time", StringType()), StructField("scored_at", StringType()),
])


@pandas_udf(StringType())
def h3_zone(lat: pd.Series, lon: pd.Series) -> pd.Series:
    """GPS point -> H3 resolution-8 zone id."""
    return pd.Series([h3.latlng_to_cell(a, b, H3_RES) for a, b in zip(lat, lon)])


def read_topic(spark, bootstrap, topic, schema):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", "latest")
           .option("failOnDataLoss", "false")
           # a broker dies -> notice fast and move to the new partition leader
           .option("kafka.request.timeout.ms", "5000")
           .option("kafka.default.api.timeout.ms", "10000")
           .option("kafka.metadata.max.age.ms", "5000")
           .option("kafka.reconnect.backoff.max.ms", "1000")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"),
                       F.col("timestamp").alias("kafka_time"))
            .select("e.*", "kafka_time"))


def main():
    p = argparse.ArgumentParser(description="RideFlow stream ETL (Spark Structured Streaming)")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095"))
    p.add_argument("--redis", default=os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    p.add_argument("--lake", default="lake")
    p.add_argument("--checkpoints", default="checkpoints")
    a = p.parse_args()

    spark = (SparkSession.builder.appName("rideflow-stream-etl").master("local[*]")
             .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1")
             .config("spark.sql.shuffle.partitions", "6")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    r = redis.Redis.from_url(a.redis)
    r.ping()
    ensure_topics(a.bootstrap)

    pings = (read_topic(spark, a.bootstrap, "driver_location", DRIVER_SCHEMA)
             .withColumn("ts", F.to_timestamp("timestamp"))
             .withColumn("zone", h3_zone("lat", "lon")))
    requests = (read_topic(spark, a.bootstrap, "ride_request", REQUEST_SCHEMA)
                .withColumn("ts", F.to_timestamp("timestamp"))
                .withColumn("zone", h3_zone("pickup_lat", "pickup_lon")))
    bookings = (read_topic(spark, a.bootstrap, "booking_scored", BOOKING_SCHEMA)
                .withColumn("ts", F.to_timestamp("request_time")))

    # ---- 1. hot store: newest position of every driver --------------------------
    def to_redis(batch, batch_id):
        latest = (batch.dropDuplicates(["event_id"])
                  .groupBy("driver_id")
                  .agg(F.max_by(F.struct("lat", "lon", "status", "zone", "ts"), "ts").alias("p"))
                  .select("driver_id", "p.*")
                  .toPandas())
        if latest.empty:
            return
        ids = latest.driver_id.tolist()
        known = r.hmget("driver:ts", ids)           # event time we already have per driver
        pipe = r.pipeline(transaction=False)
        newer = 0
        for row, old in zip(latest.itertuples(index=False), known):
            t = row.ts.timestamp()
            if old is not None and t <= float(old):  # late or duplicate ping: skip
                continue
            newer += 1
            pipe.hset("driver:ts", row.driver_id, t)
            pipe.hset(f"driver:{row.driver_id}", mapping={
                "lat": row.lat, "lon": row.lon, "status": row.status, "zone": row.zone, "ts": t})
            if row.status == "idle":
                pipe.geoadd("drivers:idle", (row.lon, row.lat, row.driver_id))
            else:
                pipe.zrem("drivers:idle", row.driver_id)
        pipe.hset("etl:stats", mapping={"last_batch": batch_id, "last_batch_drivers": newer,
                                        "last_batch_at": time.time()})
        pipe.execute()
        if batch_id % 10 == 0:                      # drivers silent for 30 s are gone
            cutoff = time.time() - 30
            gone = [d for d, t in r.hgetall("driver:ts").items() if float(t) < cutoff]
            for i in range(0, len(gone), 1000):
                part = gone[i:i + 1000]
                r.zrem("drivers:idle", *part)
                r.hdel("driver:ts", *part)
                r.delete(*[b"driver:" + d for d in part])

    q1 = (pings.writeStream.foreachBatch(to_redis).trigger(processingTime="1 second")
          .option("checkpointLocation", f"{a.checkpoints}/hot_store").start())

    # ---- 2. 1-minute sliding windows per zone ----------------------------------
    idle = (pings.where("status = 'idle'")
            .withWatermark("ts", "90 seconds")
            .dropDuplicatesWithinWatermark(["event_id"])
            .groupBy(F.window("ts", "1 minute", "10 seconds"), "zone")
            .agg(F.approx_count_distinct("driver_id").alias("n"))
            .withColumn("metric", F.lit("idle")))
    open_requests = (requests.withWatermark("ts", "90 seconds")
                     .dropDuplicatesWithinWatermark(["event_id"])
                     .groupBy(F.window("ts", "1 minute", "10 seconds"), "zone")
                     .agg(F.approx_count_distinct("request_id").alias("n"))
                     .withColumn("metric", F.lit("requests")))

    def windows_to_redis(batch, batch_id):
        rows = batch.select(F.col("window.end").alias("end"), "zone", "n", "metric").toPandas()
        if rows.empty:
            return
        now = time.time()
        pipe = r.pipeline(transaction=False)
        ends = set()
        for row in rows.itertuples(index=False):
            end = int(row.end.timestamp())
            if end > now + 10:                       # window still in the future: skip
                continue
            key = f"win:{row.metric}:{end}"
            pipe.hset(key, row.zone, int(row.n))
            pipe.expire(key, 600)
            ends.add(end)
        if ends:
            # newest window that has ended (its counts cover a full minute)
            done = [e for e in ends if e <= now]
            if done:
                pipe.set("win:latest", max(max(done), int(r.get("win:latest") or 0)))
        pipe.execute()

    q2 = (idle.writeStream.outputMode("update").foreachBatch(windows_to_redis)
          .trigger(processingTime="5 seconds").option("checkpointLocation", f"{a.checkpoints}/win_idle").start())
    q3 = (open_requests.writeStream.outputMode("update").foreachBatch(windows_to_redis)
          .trigger(processingTime="5 seconds").option("checkpointLocation", f"{a.checkpoints}/win_requests").start())

    # ---- 3. bronze lake -------------------------------------------------------
    bronze = []
    for name, df in (("driver_location", pings), ("ride_request", requests), ("booking_scored", bookings)):
        bronze.append(df.withColumn("date", F.to_date("ts"))
                      .writeStream.format("parquet").partitionBy("date")
                      .option("path", f"{a.lake}/bronze/{name}")
                      .option("checkpointLocation", f"{a.checkpoints}/bronze_{name}")
                      .trigger(processingTime="30 seconds").start())

    print("stream ETL running: Redis hot store (1 s), zone windows (5 s), bronze Parquet (30 s)", flush=True)
    while True:
        time.sleep(10)
        for q in [q1, q2, q3] + bronze:
            if q.exception():
                raise q.exception()
        prog = q1.lastProgress
        if prog:
            print(f"hot store: {prog['numInputRows']} pings in last batch, "
                  f"{prog.get('processedRowsPerSecond', 0):.0f} rows/s, "
                  f"idle drivers in Redis: {r.zcard('drivers:idle')}, latest window: {r.get('win:latest')}",
                  flush=True)


if __name__ == "__main__":
    main()
