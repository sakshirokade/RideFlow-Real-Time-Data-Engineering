# RideFlow – real-time ride hailing for New York City

Team 9, Real-Time Big Data Hackathon. Riders are matched to the nearest idle driver in
under a second, prices surge when one area floods with requests, and every booking gets an
honest ETA from a model trained on real NYC taxi trips.

Everything on screen comes live from our own simulator through Kafka, Spark, Redis and the
AI model. Nothing is pre-recorded.

## Architecture

```mermaid
flowchart LR
    SIM["simulator.py<br/>13k drivers, 5,000 events/s<br/>noise, late, duplicates"] -->|driver_location<br/>ride_request| K[("Kafka<br/>3 brokers, 6 partitions<br/>RF 3, min ISR 2")]
    APP["Rider app"] -->|ride_request| K
    K --> ETL["stream_etl.py (Spark)<br/>GPS → H3 zone<br/>1-min sliding windows"]
    ETL -->|hot store| R[("Redis<br/>GEO idle drivers<br/>zone windows, surge")]
    ETL -->|bronze| L[("Parquet lake<br/>bronze / silver / gold")]
    K --> M["matching_service.py<br/>nearest idle ≤ 3 km<br/>Redis GEOSEARCH"]
    R --> M
    M -->|ride_matched| K
    K --> AI["ai_service.py<br/>ETA model (pickup + trip)<br/>fare × surge"]
    R --> AI
    AI -->|booking_scored| K
    R --> SURGE["surge_engine.py<br/>demand / supply per zone<br/>every 30 s"]
    SURGE -->|zone_surge, zone_stats| K
    SURGE --> R
    K --> FC["demand_forecast.py<br/>next 30 min per zone<br/>+ repositioning hints"]
    FC -->|demand_forecast<br/>reposition_hints| K
    K --> WEB["web_server.py<br/>WebSocket push"]
    WEB --> APP
    WEB --> OPS["Ops dashboard<br/>heatmaps + metrics"]
    L --> BATCH["batch_etl.py (Spark)<br/>Bronze → Silver → Gold"]
```

| Layer (owner) | File | What it does |
|---|---|---|
| 1 Simulator | `simulator.py` | Both live streams at a target rate, shaped by real TLC trips: 8 m GPS noise, 0.2% GPS jumps, 5% late events (5–60 s), 2% duplicates. Surge mode for the demo. |
| 2 Ingestion | `docker-compose.yml`, `topics.py` | 3 Kafka brokers (KRaft), every topic 6 partitions, replication 3, `min.insync.replicas=2`. Producers use `acks=all` and idempotence. |
| 3 Stream ETL | `stream_etl.py` (Spark Structured Streaming) | Every GPS ping goes to an H3 res-8 zone. Newest position per driver goes to Redis each second (late and duplicate pings can't overwrite newer data). Idle drivers and requests per zone in 1-minute windows sliding every 10 s, with a 90 s watermark. All raw events go to the bronze lake. |
| Matching | `matching_service.py` | Nearest idle driver within 3 km: `GEOSEARCH` plus an atomic hold in one Lua script, so two workers can never take the same car. Duplicate requests are dropped. |
| Surge | `surge_engine.py` | Multiplier per zone from demand ÷ supply over the zone and its neighbours, compared with the city. Refreshed every 30 s, moves at most 0.5 per refresh, capped at 3×. |
| 6 AI, real time | `train_eta.py`, `ai_service.py` | Quantile gradient-boosting models (p50 and p90) trained on 1M real TLC trips. They score the pickup ETA and trip ETA of every booking in micro-batches, and the fare is base fare × surge. |
| 6 AI, batch | `demand_forecast.py` | A Poisson GBM learns demand per zone, half-hour and weekday from 30 days of history. Every minute it forecasts the next 30 min for every zone. |
| Stretch | `demand_forecast.py` | Repositioning hints: zones that will lack drivers in the next 15 min pull idle drivers from zones up to 2 rings away. Each hint names the actual nearest idle drivers. |
| 4 Batch ETL | `batch_etl.py` (Spark) | Bronze → Silver (dedupe, NYC bounds, impossible speeds, GPS jumps) → Gold daily tables: `trips_per_zone_hour`, `driver_utilisation`, `cancellations`. Writes a data quality report. |
| 5 Storage | Redis + Parquet | Redis is the hot store (GEO set, zone windows, surge, forecast). Parquet holds bronze, silver and gold, partitioned by date. |
| 7 Frontend | `web_server.py`, `web/rider.html`, `web/ops.html` | The rider app books a ride, shows fare and ETA ranges, then the driver moving on the map. The ops dashboard shows live demand, supply, surge and forecast heatmaps, repositioning hints, and the metrics panel (events/s, consumer lag, latency). Everything is pushed over WebSockets. |
| QA / reliability | `test_simulator.py`, `test_pipeline.py`, `chaos_test.py`, `run_all.py` | Tests, a kill-a-broker test, and a launcher that restarts any service that dies. |

Reference data and the real dataset: `prepare_data.py`, `reference_data.py`, `stream_trips.py` (see below).

## Setup (once)

You need Python 3.10+, Docker and Java 17+ (for Spark).

```bash
pip install -r requirements.txt
docker compose up -d                      # Kafka x3 + Redis

# Real data: a month of NYC TLC yellow-taxi trips, e.g. yellow_tripdata_2026-01.parquet
# https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
TLC=yellow_tripdata_2026-01.parquet       # or your cleaned file
python prepare_data.py $TLC               # city patterns for the simulator  -> nyc_profile.json
python reference_data.py $TLC             # base fares + 30-day history      -> data/
python train_eta.py $TLC                  # ETA model                        -> models/eta_model.joblib
python demand_forecast.py train           # demand model                     -> models/demand_model.joblib
```

To use a different (for example cleaned) TLC file, run those four lines again with the new file.

## Run everything

```bash
python run_all.py                    # all services; Ctrl+C stops everything
python run_all.py --surge-at 120     # demo: the game at Madison Square Garden ends after 2 min
```

- Rider app: http://localhost:8000. Click a pickup, click a drop, then **Request ride**.
- Ops dashboard: http://localhost:8000/ops

Each service writes to `logs/<service>.log`. While the simulator runs, you can create a file
named `SURGE_ON` to start the flood and delete it to stop it.

Teammates can run any part on its own, for example `python matching_service.py` or
`python simulator.py --rate 1000`. Every service creates the topics it needs.

Daily batch:

```bash
python batch_etl.py                  # or --date 2026-12-12
```

## Kafka topics

| Topic | From → to | Message |
|---|---|---|
| `driver_location` | simulator → Spark | `driver_id, lat, lon, speed_kmph, status, timestamp` every 3 s per driver |
| `ride_request` | simulator / rider app → matching | `request_id, rider_id, pickup/drop lat/lon, vehicle_type, timestamp` |
| `ride_matched` | matching → AI | request + `driver_id, driver_km, pickup_zone, status` |
| `booking_scored` | AI → web, bronze | + `pickup_eta_min/p90, trip_eta_min/p90, surge, fare_usd` |
| `zone_surge`, `zone_stats` | surge engine → web | multiplier, idle drivers and requests per zone |
| `demand_forecast`, `reposition_hints` | forecast → web | next 30 min per zone, where idle drivers should go |
| `pipeline_metrics` | AI → web | scoring latency, matched share |
| `taxi_trips` | stream_trips.py | the real TLC trips replayed row by row |

## Demo story (New York version)

A game ends at **Madison Square Garden**. The simulator floods the venue's zone and its
neighbours with 250 extra requests/s. On the ops dashboard you see demand turn red around
Penn Station, then surge climb over the next refreshes. Idle drivers within 5 km head to the
venue, and repositioning hints point more of them there. In the rider app, a booking from MSG
shows the surge in its fare and a longer pickup ETA.

Live resilience demo: kill a broker with `docker kill rideflow-kafka-2-1`, or kill any service
process. The dashboard keeps updating and `run_all.py` restarts the service.
`python chaos_test.py` proves no data is lost (stop the simulator first).

## The AI models

**ETA (real time):** `train_eta.py` uses features pickup lat/lon, drop lat/lon, distance,
hour and weekday. It trains on 1M trips from the TLC file, with every 5th day held out.

| | Result on held-out days |
|---|---|
| Mean absolute error | **4.37 min** (baseline from distance and hourly speed: 7.57 min) |
| Median absolute error | 2.84 min |
| Trips that finished before our p90 time | 86.6% (target 90%) |

The model learned from zone-to-zone TLC trips, so it has never seen a 200 m pickup. Pickup
ETAs are therefore capped at real driving time at that hour's median TLC speed.

**Demand forecast (batch):** one Poisson GBM over (zone lat/lon, half-hour slot, weekday)
trained on the 30-day history, tested on the last 6 days. Live forecast = (half the last
30 min + half the last 10 min × 3) × the model's growth to the next slot.

| | Per zone, next 30 min (MAE) |
|---|---|
| Ours | **0.358** |
| "Same as the last 30 min" | 0.418 |
| City total error | 7.7% |

## Tested results

All on one 4-core machine, with the whole pipeline running (`python run_all.py --surge-at 240`).

**10-minute run at 5,000 events/s**, including the Madison Square Garden surge, killing the AI
worker (`kill -9`) at 4 min and killing Kafka broker 3 at 6 min (back after 60 s):

| Target from the brief | Result |
|---|---|
| 5,000 events/s for 10 min | **5,128 events/s average** (lowest 5-s window 4,946), 0 send errors |
| AI scoring p95 < 500 ms | **38 ms** median of the p95 readings, worst 99 ms |
| End-to-end p95 < 3 s (event → pushed to screen) | **0.6 s** normally, worst 2.0 s (just after the AI worker was killed) |
| Kill a broker / stream worker, no data lost | AI worker back in 1 s, broker kill: every service kept running, see chaos test |
| Metrics panel | events/s, consumer lag (total and per service), hot-store age, scoring p95, event → screen p95 |

Other numbers from that run: consumer lag about 100 messages normally (peak 28k for a few
seconds while the killed AI worker restarted, then back to ~100). The Redis hot store is
0.9 s old (median). 96–100% of requests found an idle driver within 3 km.

**Chaos test** (`python chaos_test.py`): 5,000 events/s for 120 s, broker kafka-2 killed with
`docker kill` at 30 s and started again at 70 s.

| | |
|---|---|
| Simulator sent | 599,847 |
| Delivery errors | 0 |
| Landed in Kafka | 599,847 |
| Read back from Kafka | 599,847 |
| Result | **PASS: no message lost** |

The simulator kept sending 5,000 events/s the whole time the broker was down. One thing we
saw: while a broker is down, Spark's Kafka reader can pause for up to ~45 s before it moves
to the new leader. Matching and AI keep working from the last driver positions in Redis, and
Spark catches up with nothing lost, because Kafka keeps every message.

**Rider app in a real browser** (Chrome, automated): booking from MSG to the Upper East
Side. Driver 0.14 km away, fare $18.16, pickup 1–2 min, trip 14–19 min for 5.5 km.
**Booking → screen 306 ms** (model scoring 27 ms). The taxi then drove to the pickup on the
map. No JavaScript errors.

**Batch ETL** on everything collected (13.9M pings, 1.7M requests, 1.2M bookings + 30-day history):

| Table | Rows in | Duplicates removed | Invalid removed | Rows out |
|---|---|---|---|---|
| driver_location | 13,854,715 | 377,184 | 76,500 (GPS jumps) | 13,401,031 |
| ride_request | 1,675,318 | 249,606 | 0 | 1,425,712 |
| booking_scored | 1,244,489 | 4,773 | 0 | 1,239,716 |
| trip_history | 608,601 | 0 | 0 | 608,601 |

(Most of the duplicate requests are from our early test runs, which used a fixed seed and so
sent the same request ids again. The simulator's own duplicate rate is 2%.)

Gold: `trips_per_zone_hour` has 103k rows, `driver_utilisation` 371k and `cancellations` 108k
(history cancel rate 8.0%). It takes about 2 minutes.

**Tests:** 38 pass (`pytest`, with Kafka and Redis).

## Tests

```bash
pytest -v                                                  # logic tests, no services needed
KAFKA_BOOTSTRAP=localhost:9092 REDIS_URL=redis://localhost:6379/0 pytest -v   # + Kafka and Redis
python chaos_test.py                                       # kill a broker mid-run, check nothing is lost
```

## The simulator in detail

- **Drivers:** at 5,000 events/s there are 13,235 drivers in Manhattan, Queens, Brooklyn
  and the Bronx, in the same proportion as real pickups. They drive between real taxi zones
  at the real median speed for the hour (about 25 km/h at 5 AM, 13 km/h in the afternoon).
  Trips are about 3 km by road, like TLC trips. About 30% of drivers are idle at any time.
- **Requests:** about 490/s. Pickup zones are as busy as in the data, and drops come from
  each zone's real top 25 destinations.
- **Faults:** GPS noise, GPS jumps, late events and duplicates, as listed above. A late event
  keeps its original timestamp, and a duplicate keeps its `event_id`.
- **Rider app bookings:** the simulator also listens to `booking_scored`. When a real app
  booking (`rider_id` starting with `WEB-`) gets a driver, that car really drives to the
  pickup and then to the drop. That is the car you see moving.

Options: `--rate`, `--late`, `--dup`, `--gps-noise`, `--surge-at`, `--surge-for`,
`--venue msg|yankee|barclays`, `--duration`, `--sink kafka|print|none`, `--seed`.

## Reference data

All of it is made from the TLC file:

- **Zone map:** `nyc_h3_zones.csv` covers 1,058 H3 res-8 cells → TLC taxi zone and borough.
- **Base fares:** `data/base_fares.csv`. Standard is fitted on 2.2M metered fares: $2.23 + $1.57/km + $0.52/min. The other types are multiples: shared ×0.75, comfort ×1.3, xl ×1.6, black ×2.2.
- **30-day history:** `data/trip_history.parquet`, about 608k trips, each a copy of a real trip with rider, driver, vehicle, surge, fare and status added (92% completed, 8% cancelled).
