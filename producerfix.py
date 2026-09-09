#!/usr/bin/env python3
"""
producer.py
Producer Kafka yang mengambil data harga dari CryptoCompare dan mengirim JSON ke topic.
Dependencies:
  pip install kafka-python requests
"""
import os
import time
import json
import signal
import sys
from datetime import datetime
import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

# Konfigurasi (ubah bila perlu)
BOOTSTRAP_SERVERS = "192.168.110.187:9092"
TOPIC = os.getenv("KAFKA_TOPIC", "cryptocompare")

# API Key — default diisi dari env var atau langsung dari string yang kamu berikan
API_KEY = os.getenv("CRYPTOCOMPARE_API_KEY", "de3834fe51d4e3b14098785904c8a0eba0d3cc08e2bc40cb4068f15eed535282")

# Daftar simbol yang ingin diambil (fsym) dan target currency (tsyms)
SYMBOLS = os.getenv("SYMBOLS", "BTC,ETH,XRP").split(",")
TARGET_CURRENCIES = os.getenv("TARGETS", "USD,IDR").split(",")

# Interval antara panggilan (detik)
INTERVAL = int(os.getenv("POLL_INTERVAL", "1"))

# Endpoint CryptoCompare: gunakan 'price' endpoint per pasangan sederhana
BASE_URL = "https://min-api.cryptocompare.com/data/price"

producer = None
running = True


def graceful_exit(signum, frame):
    """Handle graceful shutdown"""
    global running
    print("\n[INFO] Terminating producer gracefully...")
    running = False


signal.signal(signal.SIGINT, graceful_exit)
signal.signal(signal.SIGTERM, graceful_exit)


def make_producer():
    """Create Kafka producer with retry logic"""
    max_retries = 5
    retry_delay = 5
    
    for attempt in range(max_retries):
        try:
            print(f"[INFO] Connecting to Kafka broker at {BOOTSTRAP_SERVERS}... (attempt {attempt + 1}/{max_retries})")
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=5,
                request_timeout_ms=30000,
                api_version_auto_timeout_ms=10000
            )
            print("[SUCCESS] Connected to Kafka broker!")
            return producer
        except NoBrokersAvailable as e:
            print(f"[ERROR] No Kafka brokers available: {e}")
            if attempt < max_retries - 1:
                print(f"[INFO] Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                print("[FATAL] Could not connect to Kafka after multiple attempts. Exiting.")
                sys.exit(1)
        except Exception as e:
            print(f"[ERROR] Failed to create producer: {e}")
            if attempt < max_retries - 1:
                print(f"[INFO] Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                print("[FATAL] Could not create producer after multiple attempts. Exiting.")
                sys.exit(1)


def fetch_price(fsym, tsyms):
    """Fetch cryptocurrency price from CryptoCompare API"""
    params = {
        "fsym": fsym,
        "tsyms": ",".join(tsyms),
        "api_key": API_KEY
    }
    try:
        r = requests.get(BASE_URL, params=params, timeout=10)
        r.raise_for_status()
        data = r.json()
        
        # Check for API error response
        if "Response" in data and data["Response"] == "Error":
            print(f"[ERROR] API error for {fsym}: {data.get('Message', 'Unknown error')}")
            return None
            
        return data
    except requests.exceptions.Timeout:
        print(f"[ERROR] Timeout fetching {fsym}")
        return None
    except requests.exceptions.RequestException as e:
        print(f"[ERROR] Request failed for {fsym}: {e}")
        return None
    except Exception as e:
        print(f"[ERROR] Unexpected error fetching {fsym}: {e}")
        return None

def main():
    """Main producer loop"""
    global producer
    
    print("=" * 60)
    print("Kafka CryptoCompare Producer")
    print("=" * 60)
    print(f"Kafka Broker: {BOOTSTRAP_SERVERS}")
    print(f"Topic: {TOPIC}")
    print(f"Symbols: {', '.join(SYMBOLS)}")
    print(f"Target Currencies: {', '.join(TARGET_CURRENCIES)}")
    print(f"Poll Interval: {INTERVAL} seconds")
    print("=" * 60)
    
    # Initialize producer
    producer = make_producer()
    
    message_count = 0
    error_count = 0
    
    try:
        while running:
            ts = datetime.utcnow().isoformat() + "Z"
            
            for sym in SYMBOLS:
                sym = sym.strip().upper()
                
                # Fetch price data
                data = fetch_price(sym, TARGET_CURRENCIES)
                if data is None:
                    error_count += 1
                    continue
                
                # Prepare payload
                payload = {
                    "timestamp": ts,
                    "symbol": sym,
                    "prices": data
                }
                
                # Send to Kafka
                try:
                    future = producer.send(TOPIC, payload)
                    result = future.get(timeout=10)
                    message_count += 1
                    print(f"[{message_count}] Sent: {sym} -> {payload['prices']}")
                except KafkaError as ke:
                    error_count += 1
                    print(f"[ERROR] Kafka error sending {sym}: {ke}")
                except Exception as e:
                    error_count += 1
                    print(f"[ERROR] Failed to send {sym}: {e}")
            
            # Wait before next iteration
            slept = 0
            while running and slept < INTERVAL:
                time.sleep(1)
                slept += 1
                
    except KeyboardInterrupt:
        print("\n[INFO] Received keyboard interrupt")
    except Exception as e:
        print(f"\n[FATAL] Unexpected error in main loop: {e}")
    finally:
        # Cleanup
        print("\n[INFO] Shutting down producer...")
        print(f"[STATS] Messages sent: {message_count}, Errors: {error_count}")
        
        if producer:
            try:
                print("[INFO] Flushing remaining messages...")
                producer.flush(timeout=10)
                print("[INFO] Closing producer...")
                producer.close()
                print("[SUCCESS] Producer closed cleanly")
            except Exception as e:
                print(f"[ERROR] Error during cleanup: {e}")
        
        print("[INFO] Producer stopped.")


if __name__ == "__main__":
    main()