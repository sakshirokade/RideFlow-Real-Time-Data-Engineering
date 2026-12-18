"""
RideFlow chaos test - kill one Kafka broker in the middle of a full-speed run, prove
nothing is lost.

  1. checks nothing else is writing to the input topics (stop the simulator first)
  2. notes the end offset of every partition of driver_location and ride_request
  3. runs the simulator at --rate events/s for --seconds
  4. at --kill-at seconds: `docker kill` one broker (default kafka-2), the hard way
  5. at --restart-at seconds: starts it again; it catches up from the other two
  6. checks:  messages that landed in Kafka  ==  messages the simulator had acknowledged
              (acks=all + min.insync.replicas=2: an ack means 2 brokers have it)
     and reads every one of them back from Kafka, to prove they are readable too.

    python chaos_test.py                       # 5,000 ev/s for 120 s, kill at 30 s, back at 70 s
    python chaos_test.py --broker kafka-3 --seconds 180
"""

import argparse
import re
import subprocess
import sys
import threading
import time

from confluent_kafka import Consumer, TopicPartition

TOPICS = ["driver_location", "ride_request"]
PARTITIONS = 6


def end_offsets(c):
    for _ in range(30):              # leaders move while a broker comes back: retry
        try:
            return {(t, p): c.get_watermark_offsets(TopicPartition(t, p), timeout=10, cached=False)[1]
                    for t in TOPICS for p in range(PARTITIONS)}
        except Exception as e:
            print("   (waiting for partition leaders:", e, ")")
            time.sleep(2)
    sys.exit("Kafka did not recover")


def container(broker):
    out = subprocess.run(["docker", "ps", "-a", "--format", "{{.Names}}"], capture_output=True, text=True).stdout
    names = [n for n in out.split() if n.endswith(f"{broker}-1") or n == broker]
    if not names:
        sys.exit(f"no container for {broker}; is docker compose up?")
    return names[0]


def main():
    p = argparse.ArgumentParser(description="Kill a Kafka broker mid-run and check no data is lost")
    p.add_argument("--bootstrap", default="localhost:9092,localhost:9094,localhost:9095")
    p.add_argument("--broker", default="kafka-2")
    p.add_argument("--rate", type=float, default=5000)
    p.add_argument("--seconds", type=float, default=120)
    p.add_argument("--kill-at", type=float, default=30)
    p.add_argument("--restart-at", type=float, default=70)
    a = p.parse_args()

    probe = Consumer({"bootstrap.servers": a.bootstrap, "group.id": "chaos-probe"})
    before = end_offsets(probe)
    time.sleep(5)
    if end_offsets(probe) != before:
        sys.exit("Something else is writing to the topics. Stop the simulator, then run this again.")

    name = container(a.broker)
    print(f"start: {sum(before.values()):,} messages already in {TOPICS}")
    sim = subprocess.Popen([sys.executable, "simulator.py", "--rate", str(a.rate), "--duration", str(a.seconds),
                            "--bootstrap", a.bootstrap], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    lines = []

    def read():
        for line in sim.stdout:
            lines.append(line.rstrip())
            if "rdkafka" not in line:               # client reconnect noise
                print("   sim |", line.rstrip(), flush=True)
    threading.Thread(target=read, daemon=True).start()

    start = time.time()
    killed = restarted = False
    while sim.poll() is None:
        t = time.time() - start
        if not killed and t >= a.kill_at:
            subprocess.run(["docker", "kill", name], capture_output=True)
            print(f">>> {t:5.0f}s  KILLED broker {name}", flush=True)
            killed = True
        if killed and not restarted and t >= a.restart_at:
            subprocess.run(["docker", "start", name], capture_output=True)
            print(f">>> {t:5.0f}s  restarted broker {name}", flush=True)
            restarted = True
        time.sleep(0.5)
    if not restarted:
        subprocess.run(["docker", "start", name], capture_output=True)
    time.sleep(2)

    done = next((l for l in lines if l.startswith("done:")), "")
    sent = int(re.search(r"'sent': (\d+)", done).group(1))
    errors = int(re.search(r"'errors': (\d+)", done).group(1))
    acked = sent - errors

    after = end_offsets(probe)
    landed = sum(after[k] - before[k] for k in after)

    # read everything back
    reader = Consumer({"bootstrap.servers": a.bootstrap, "group.id": f"chaos-read-{time.time()}",
                       "enable.auto.commit": False})
    reader.assign([TopicPartition(t, p, before[(t, p)]) for t, p in before])
    read_back, quiet = 0, time.time()
    while read_back < landed and time.time() - quiet < 20:
        msgs = reader.consume(num_messages=10000, timeout=1)
        for m in msgs:
            if not m.error() and m.offset() < after[(m.topic(), m.partition())]:
                read_back += 1
        if msgs:
            quiet = time.time()
    reader.close()

    print()
    print(f"simulator sent           {sent:,}")
    print(f"delivery errors          {errors:,}")
    print(f"acknowledged by Kafka    {acked:,}")
    print(f"landed in Kafka          {landed:,}")
    print(f"read back from Kafka     {read_back:,}")
    ok = errors == 0 and landed == acked == read_back
    print("RESULT:", "PASS - broker killed mid-run, no message lost" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
