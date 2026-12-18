"""
RideFlow batch ETL (Spark) - Bronze -> Silver -> Gold, once a day.

  Bronze  raw events exactly as they came out of Kafka
            lake/bronze/driver_location, ride_request, booking_scored   (written live by stream_etl.py)
            data/trip_history.parquet                                    (30 days, from your TLC file)
  Silver  cleaned: duplicates removed (event_id / request_id), points outside New York,
          impossible speeds and GPS jumps (> 150 km/h from the previous ping) dropped
                                                               -> lake/silver/<table>
  Gold    daily tables for analysts and dashboards            -> lake/gold/<table>
            trips_per_zone_hour   trips per H3 zone per hour (history + live bookings)
            driver_utilisation    per driver per day: online minutes, busy minutes, utilisation
            cancellations         per zone per hour: rider / driver cancellations, unfulfilled
  Quality report  rows in, duplicates, invalid rows, rows out  -> lake/quality/<date>.json

    python batch_etl.py                  # all dates found
    python batch_etl.py --date 2026-12-12
"""

import argparse
import json
import os
from datetime import date as date_type

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

NYC_BOX = {"lat": (40.48, 40.93), "lon": (-74.27, -73.68)}
PING_SECONDS = 3          # each ping stands for 3 s of a driver's time


def in_nyc(lat, lon):
    return (F.col(lat).between(*NYC_BOX["lat"])) & (F.col(lon).between(*NYC_BOX["lon"]))


def read_bronze(spark, lake, name, day):
    path = f"{lake}/bronze/{name}"
    if not os.path.exists(path):
        return None
    df = spark.read.parquet(path)
    return df.where(F.col("date") == day) if day else df


def main():
    p = argparse.ArgumentParser(description="RideFlow batch ETL: Bronze -> Silver -> Gold")
    p.add_argument("--lake", default="lake")
    p.add_argument("--history", default="data/trip_history.parquet")
    p.add_argument("--date", help="only this day (YYYY-MM-DD)")
    a = p.parse_args()

    spark = (SparkSession.builder.appName("rideflow-batch-etl").master("local[*]")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    day = date_type.fromisoformat(a.date) if a.date else None
    quality = {}

    def report(name, raw, deduped, clean):
        quality[name] = {"rows_in": raw, "duplicates_removed": raw - deduped,
                         "invalid_removed": deduped - clean, "rows_out": clean}
        print(f"  {name:16} in {raw:>10,}  dups -{raw - deduped:>8,}  invalid -{deduped - clean:>7,}  out {clean:>10,}")

    print("Silver (clean):")
    # ---- driver pings ------------------------------------------------------------
    pings = read_bronze(spark, a.lake, "driver_location", day)
    silver_pings = None
    if pings is not None:
        raw = pings.count()
        d = pings.dropDuplicates(["event_id"])
        n1 = d.count()
        d = d.where(in_nyc("lat", "lon") & F.col("speed_kmph").between(0, 120)
                    & F.col("status").isin("idle", "on_trip", "offline") & F.col("ts").isNotNull())
        # GPS jumps: a ping that is impossibly far from the same driver's previous ping
        # (bad fix between tall buildings) -> implied speed over 150 km/h is dropped
        w = Window.partitionBy("driver_id").orderBy("ts")
        km = F.sqrt(((F.col("lat") - F.lag("lat").over(w)) * 111.0) ** 2 +
                    ((F.col("lon") - F.lag("lon").over(w)) * 84.0) ** 2)
        secs = F.col("ts").cast("double") - F.lag("ts").over(w).cast("double")
        d = d.withColumn("gap_s", secs).withColumn("jump_kmph", km / (secs / 3600))
        d = d.where(F.col("jump_kmph").isNull() | (F.col("gap_s") <= 0) | (F.col("jump_kmph") < 150))
        d = d.select("event_id", "driver_id", "lat", "lon", "speed_kmph", "status", "zone", "ts", "date")
        d.write.mode("overwrite").partitionBy("date").parquet(f"{a.lake}/silver/driver_location")
        silver_pings = spark.read.parquet(f"{a.lake}/silver/driver_location")
        report("driver_location", raw, n1, silver_pings.count())

    # ---- ride requests ------------------------------------------------------------
    reqs = read_bronze(spark, a.lake, "ride_request", day)
    if reqs is not None:
        raw = reqs.count()
        d = reqs.dropDuplicates(["request_id"])
        n1 = d.count()
        d = d.where(in_nyc("pickup_lat", "pickup_lon") & in_nyc("drop_lat", "drop_lon") & F.col("ts").isNotNull())
        d = d.drop("kafka_time", "timestamp")
        d.write.mode("overwrite").partitionBy("date").parquet(f"{a.lake}/silver/ride_request")
        report("ride_request", raw, n1, spark.read.parquet(f"{a.lake}/silver/ride_request").count())

    # ---- scored bookings ------------------------------------------------------------
    books = read_bronze(spark, a.lake, "booking_scored", day)
    silver_books = None
    if books is not None:
        raw = books.count()
        d = books.dropDuplicates(["request_id"])
        n1 = d.count()
        d = d.where(F.col("ts").isNotNull() & (F.col("fare_usd") > 0) & (F.col("trip_eta_min") > 0))
        d = d.drop("kafka_time")
        d.write.mode("overwrite").partitionBy("date").parquet(f"{a.lake}/silver/booking_scored")
        silver_books = spark.read.parquet(f"{a.lake}/silver/booking_scored")
        report("booking_scored", raw, n1, silver_books.count())

    # ---- 30-day trip history (reference data) ----------------------------------------
    hist = spark.read.parquet(a.history)
    raw = hist.count()
    h = hist.dropDuplicates(["trip_id"])
    n1 = h.count()
    h = (h.where(in_nyc("pickup_lat", "pickup_lon")
                 & ((F.col("status") != "completed") | (F.col("distance_km") > 0)))
          .withColumn("date", F.to_date("requested_at"))
          .withColumn("hour", F.hour("requested_at")))
    if day:
        h = h.where(F.col("date") == day)
    report("trip_history", raw, n1, h.count())

    # ================================ Gold ===========================================
    print("Gold (daily tables):")
    # 1. trips per zone per hour
    from_history = (h.where(F.col("status") == "completed")
                    .groupBy("date", "hour", F.col("pickup_h3").alias("zone"))
                    .agg(F.count("*").alias("trips"), F.round(F.avg("fare_usd"), 2).alias("avg_fare_usd"),
                         F.round(F.avg("duration_min"), 1).alias("avg_trip_min"))
                    .withColumn("source", F.lit("history")))
    tables = [from_history]
    if silver_books is not None:
        tables.append(silver_books.where(F.col("status") == "matched")
                      .withColumn("hour", F.hour("ts"))
                      .groupBy("date", "hour", F.col("pickup_zone").alias("zone"))
                      .agg(F.count("*").alias("trips"), F.round(F.avg("fare_usd"), 2).alias("avg_fare_usd"),
                           F.round(F.avg("trip_eta_min"), 1).alias("avg_trip_min"))
                      .withColumn("source", F.lit("live")))
    tpz = tables[0] if len(tables) == 1 else tables[0].unionByName(tables[1])
    tpz.write.mode("overwrite").partitionBy("date").parquet(f"{a.lake}/gold/trips_per_zone_hour")
    print(f"  trips_per_zone_hour  {tpz.count():,} rows")

    # 2. driver utilisation = busy time / online time
    util_hist = (h.where(F.col("status") == "completed")
                 .groupBy("date", "driver_id")
                 .agg(F.count("*").alias("trips"), F.round(F.sum("duration_min"), 1).alias("busy_min"))
                 .withColumn("online_min", F.lit(None).cast("double"))
                 .withColumn("utilisation", F.lit(None).cast("double"))
                 .withColumn("source", F.lit("history")))
    util = util_hist
    if silver_pings is not None:
        live = (silver_pings.groupBy("date", "driver_id")
                .agg(F.sum(F.when(F.col("status") == "on_trip", PING_SECONDS / 60)).alias("busy_min"),
                     F.sum(F.when(F.col("status") != "offline", PING_SECONDS / 60)).alias("online_min"))
                .fillna(0, ["busy_min"])
                .withColumn("utilisation", F.round(F.col("busy_min") / F.col("online_min"), 3))
                .withColumn("busy_min", F.round("busy_min", 1))
                .withColumn("online_min", F.round("online_min", 1))
                .withColumn("trips", F.lit(None).cast("long"))
                .withColumn("source", F.lit("live")))
        util = util_hist.unionByName(live)
    util.write.mode("overwrite").partitionBy("date").parquet(f"{a.lake}/gold/driver_utilisation")
    print(f"  driver_utilisation   {util.count():,} rows")

    # 3. cancellations (and requests nobody could serve)
    canc = (h.groupBy("date", "hour", F.col("pickup_h3").alias("zone"))
            .agg(F.count("*").alias("requests"),
                 F.sum(F.when(F.col("status") == "cancelled_by_rider", 1).otherwise(0)).alias("cancelled_by_rider"),
                 F.sum(F.when(F.col("status") == "cancelled_by_driver", 1).otherwise(0)).alias("cancelled_by_driver"))
            .withColumn("unfulfilled", F.lit(0).cast("long"))
            .withColumn("source", F.lit("history")))
    if silver_books is not None:
        live = (silver_books.withColumn("hour", F.hour("ts"))
                .groupBy("date", "hour", F.col("pickup_zone").alias("zone"))
                .agg(F.count("*").alias("requests"),
                     F.sum(F.when(F.col("status") != "matched", 1).otherwise(0)).alias("unfulfilled"))
                .withColumn("cancelled_by_rider", F.lit(0).cast("long"))
                .withColumn("cancelled_by_driver", F.lit(0).cast("long"))
                .withColumn("source", F.lit("live")))
        canc = canc.unionByName(live)
    canc = canc.withColumn("cancel_rate", F.round(
        (F.col("cancelled_by_rider") + F.col("cancelled_by_driver") + F.col("unfulfilled")) / F.col("requests"), 3))
    canc.write.mode("overwrite").partitionBy("date").parquet(f"{a.lake}/gold/cancellations")
    print(f"  cancellations        {canc.count():,} rows")

    os.makedirs(f"{a.lake}/quality", exist_ok=True)
    name = a.date or "all"
    with open(f"{a.lake}/quality/{name}.json", "w") as f:
        json.dump(quality, f, indent=2)
    print(f"quality report: {a.lake}/quality/{name}.json")
    spark.stop()


if __name__ == "__main__":
    main()
