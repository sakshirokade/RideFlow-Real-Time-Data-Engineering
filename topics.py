"""
Every Kafka topic RideFlow uses, in one place.

Run `python topics.py` once after `docker compose up -d` (every service also
calls ensure_topics() on start, so the order you start things in does not matter).
"""
import os
import time

TOPICS = {
    "driver_location":  "simulator -> GPS ping every 3 s per driver",
    "ride_request":     "simulator / rider app -> a new booking",
    "ride_matched":     "matching_service -> request + nearest idle driver",
    "booking_scored":   "ai_service -> match + ETA (AI) + fare with surge",
    "zone_surge":       "surge_engine -> multiplier per H3 zone every 30 s",
    "zone_stats":       "surge_engine -> idle drivers / open requests per zone",
    "demand_forecast":  "demand_forecast -> requests per zone next 30 min",
    "reposition_hints": "demand_forecast -> where idle drivers should go",
    "pipeline_metrics": "web_server -> events/s, consumer lag, latency",
    "taxi_trips":       "stream_trips -> real TLC trips replayed",
}
PARTITIONS = 6


def ensure_topics(bootstrap=None, names=None):
    """Create any missing topic: 6 partitions, 3 replicas, min.insync 2."""
    from confluent_kafka.admin import AdminClient, NewTopic
    bootstrap = bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9095")
    admin = AdminClient({"bootstrap.servers": bootstrap})
    meta = admin.list_topics(timeout=30)
    replicas = min(3, len(meta.brokers))
    missing = [t for t in (names or TOPICS) if t not in meta.topics]
    if not missing:
        return []
    new = [NewTopic(t, num_partitions=PARTITIONS, replication_factor=replicas,
                    config={"min.insync.replicas": str(min(2, replicas))}) for t in missing]
    for topic, future in admin.create_topics(new).items():
        try:
            future.result()
        except Exception as e:
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise
    return missing


if __name__ == "__main__":
    made = ensure_topics()
    print("created:", ", ".join(made) if made else "nothing, all topics exist")
    for t, what in TOPICS.items():
        print(f"  {t:18} {what}")


def safe_commit(consumer, tries=30):
    """Commit consumer offsets, riding out a broker failover (coordinator moving)."""
    for i in range(tries):
        try:
            consumer.commit(asynchronous=False)
            return True
        except Exception as e:                 # e.g. COORDINATOR_LOAD_IN_PROGRESS
            if "NO_OFFSET" in str(e):           # nothing new to commit
                return True
            time.sleep(min(0.2 * (i + 1), 2))
    print("commit still failing; will commit with the next batch", flush=True)
    return False
