#!/usr/bin/env python3
import os
import json
import signal
from kafka import KafkaConsumer
from cassandra.cluster import Cluster
from datetime import datetime

BOOTSTRAP_SERVERS = "192.168.118.117:9092"
TOPIC = os.getenv("KAFKA_TOPIC", "cryptocompare")
GROUP_ID = os.getenv("KAFKA_GROUP", "cryptocompare-consumers")
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "crypto")
TABLE = os.getenv("CASSANDRA_TABLE", "fix")

running = True

def graceful_exit(signum, frame):
    global running
    print("Terminating consumer...")
    running = False

signal.signal(signal.SIGINT, graceful_exit)
signal.signal(signal.SIGTERM, graceful_exit)

# ---------------- Cassandra connection ----------------
cluster = Cluster(["192.168.118.13"])
session = cluster.connect("crypto")

# ---------------- Kafka consumer ----------------
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id=GROUP_ID,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    consumer_timeout_ms=1000
)

print(f"Consumer started -> Kafka: {BOOTSTRAP_SERVERS}, topic: {TOPIC}, group: {GROUP_ID}")

# ---------------- Main loop ----------------
try:
    while running:
        for msg in consumer:
            data = msg.value
            ts = data.get("timestamp")
            sym = data.get("symbol")
            prices = data.get("prices", {})

            price = prices.get("USD", 0)
            volume = 0

            if isinstance(ts, str):
                try:
                    ts_dt = datetime.fromisoformat(ts.replace("Z",""))
                except Exception:
                    ts_dt = datetime.utcnow()
            else:
                ts_dt = datetime.utcnow()

            # ============================
            # INSERT KE TABEL FIX (BATCH)
            # ============================
            try:
                session.execute(
                    f"INSERT INTO {TABLE} (symbol, price, volume, timestamp, is_sent_to_kafka) VALUES (%s,%s,%s,%s,%s)",
                    (sym, price, volume, ts_dt, True)
                )
                print(f"[BATCH] Saved {sym} at {ts_dt} -> {price}")
            except Exception as e:
                print("Error saving to Cassandra (fix):", e)

            # ====================================
            # INSERT KE TABEL FIX_STREAMING (TTL)
            # ====================================
            try:
                session.execute(
                    "INSERT INTO fix_streaming (symbol, price, volume, timestamp, is_sent_to_kafka) VALUES (%s,%s,%s,%s,%s)",
                    (sym, price, volume, ts_dt, True)
                )
                print(f"[STREAMING] Saved {sym} at {ts_dt} -> {price}")
            except Exception as e:
                print("Error saving to Cassandra (fix_streaming):", e)

except Exception as e:
    print("Error consuming messages:", e)

finally:
    consumer.close()
    print("Consumer stopped.")

