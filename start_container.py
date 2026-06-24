#!/usr/bin/env python3
# start_container.py
# FraudGuard Sentinel - Container Startup Script
# Course: CSDS4473 | UCP

import subprocess
import time
import os
import sys
import signal

processes = []

def cleanup(sig=None, frame=None):
    print("\n\nStopping all services...")
    for p in processes:
        try:
            p.terminate()
        except:
            pass
    sys.exit(0)

signal.signal(signal.SIGTERM, cleanup)
signal.signal(signal.SIGINT, cleanup)

print("="*50)
print("  FraudGuard Sentinel - Container Mode")
print("="*50)

# Clean old data
print("\n  Cleaning old data...")
os.system("rm -rf output/fraud_alerts output/checkpoint_* output/live_data.json")
os.system("mkdir -p output/fraud_alerts output")
print("  Fresh start ready!")

kafka_broker = os.environ.get('KAFKA_BROKER', 'kafka:9092')
print(f"\n  Kafka broker: {kafka_broker}")
print("  Waiting 10 seconds for Kafka to be ready...")
time.sleep(10)

# [1] Start Streaming Consumer (writes live_data.json directly)
print("\n[1] Starting Streaming Consumer...")
consumer = subprocess.Popen(
    [sys.executable, "scripts/streaming_consumer.py"],
    env={**os.environ, 'KAFKA_BROKER': kafka_broker}
)
processes.append(consumer)
print("    Waiting 30 seconds to initialize Spark...")
time.sleep(30)

# [2] Start Producer
print("\n[2] Starting Producer...")
producer = subprocess.Popen(
    [sys.executable, "scripts/producer.py"],
    env={**os.environ, 'KAFKA_BROKER': kafka_broker}
)
processes.append(producer)

# NOTE: update_dashboard.py not needed
# Spark directly writes to live_data.json now

# [3] Start HTTP Server
print("\n[3] Starting HTTP Server on port 3000...")
server = subprocess.Popen(
    [sys.executable, "-m", "http.server", "3000"],
    env={**os.environ}
)
processes.append(server)

print("\n" + "="*50)
print("  ALL SERVICES STARTED!")
print("="*50)
print("\n  Browser: http://localhost:3000/dashboard.html")
print("\n  Press Ctrl+C to stop")
print("="*50 + "\n")

try:
    while True:
        time.sleep(5)
        if producer.poll() is not None:
            print("\n  Producer stopped — restarting...")
            producer = subprocess.Popen(
                [sys.executable, "scripts/producer.py"],
                env={**os.environ, 'KAFKA_BROKER': kafka_broker}
            )
            processes[1] = producer
except KeyboardInterrupt:
    cleanup()
