"""
Start the whole RideFlow pipeline with one command (Windows, Mac or Linux).

    docker compose up -d          # 3 Kafka brokers + Redis (once)
    python run_all.py             # everything else; Ctrl+C stops it all
    python run_all.py --no-simulator          # if a teammate runs the simulator elsewhere
    python run_all.py --surge-at 120          # demo: Madison Square Garden flood at 2 min

Then open  http://localhost:8000      rider app
           http://localhost:8000/ops  ops dashboard

Every service runs as its own process and is restarted if it dies (so you can kill a
stream worker live in the demo and watch it come back). Logs go to logs/<service>.log.
"""

import argparse
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))


def services(a):
    py = sys.executable
    s = [
        ("stream_etl", [py, "stream_etl.py"]),           # Spark: hot store + windows + bronze
        ("matching", [py, "matching_service.py"]),
        ("ai", [py, "ai_service.py"]),
        ("surge", [py, "surge_engine.py"]),
        ("forecast", [py, "demand_forecast.py", "run"]),
        ("web", [py, "web_server.py", "--port", str(a.port)]),
    ]
    if not a.no_simulator:
        sim = [py, "simulator.py", "--rate", str(a.rate)]
        if a.surge_at is not None:
            sim += ["--surge-at", str(a.surge_at)]
        s.append(("simulator", sim))
    return s


def check_ready():
    missing = [f for f in ("models/eta_model.joblib", "models/demand_model.joblib",
                           "data/base_fares.csv", "nyc_profile.json") if not os.path.exists(os.path.join(HERE, f))]
    if missing:
        sys.exit("Missing " + ", ".join(missing) + ".\nRun the one-time setup first (see README, 'Setup'):\n"
                 "  python reference_data.py <tlc.parquet>\n  python train_eta.py <tlc.parquet>\n"
                 "  python demand_forecast.py train")


def main():
    p = argparse.ArgumentParser(description="Run the whole RideFlow pipeline")
    p.add_argument("--rate", type=float, default=5000)
    p.add_argument("--surge-at", type=float)
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--no-simulator", action="store_true")
    a = p.parse_args()
    os.chdir(HERE)
    check_ready()
    os.makedirs("logs", exist_ok=True)

    from topics import ensure_topics
    for _ in range(30):                      # wait for Kafka to be up
        try:
            ensure_topics()
            break
        except Exception as e:
            print("waiting for Kafka...", e)
            time.sleep(3)

    running = {}

    def start(name, cmd):
        log = open(f"logs/{name}.log", "a")
        running[name] = (subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT), cmd)
        print(f"started {name:10} pid {running[name][0].pid}   log: logs/{name}.log", flush=True)

    todo = services(a)
    start(*todo[0])                          # Spark first: it fills Redis that the others read
    print("waiting 40 s for Spark to start...", flush=True)
    time.sleep(40)
    for name, cmd in todo[1:]:
        start(name, cmd)
    print(f"\nrider app  http://localhost:{a.port}\nops        http://localhost:{a.port}/ops\n"
          "Ctrl+C to stop everything.\n", flush=True)
    try:
        while True:
            time.sleep(2)
            for name, (proc, cmd) in list(running.items()):
                if proc.poll() is not None:
                    if name == "simulator" and proc.returncode == 0:
                        continue                 # finished its --duration
                    print(f"{time.strftime('%H:%M:%S')}  {name} stopped (code {proc.returncode}), restarting",
                          flush=True)
                    start(name, cmd)
    except KeyboardInterrupt:
        print("stopping...")
    finally:
        for proc, _ in running.values():
            proc.terminate()
        for proc, _ in running.values():
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    main()
