#!/usr/bin/env python3
"""
producer_telegram_smart_pricemulti.py
Logika sama seperti sebelumnya, hanya fetch diganti pricemulti + smart delay.
"""

import os
import time
import json
import signal
from datetime import datetime
import requests
from kafka import KafkaProducer

# =====================
# CONFIGURATION
# =====================
BOOTSTRAP_SERVERS = "192.168.240.117"
TOPIC = os.getenv("KAFKA_TOPIC", "cryptocompare")

API_KEY = os.getenv("CRYPTOCOMPARE_API_KEY",
                    "254196fe1c870c4c398fa1da4c6e93262de6c16a8f9db738c27236db7c2bbb73")

SYMBOLS = os.getenv("SYMBOLS", "BTC,ETH,XRP").split(",")
TARGET_CURRENCIES = os.getenv("TARGETS", "USD,IDR").split(",")

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN",
                           "8457685569:AAGYbi48Tjis6ryBk9IpQ2TuFEdsJvUivX0")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "1287379940")

INTERVAL = int(os.getenv("POLL_INTERVAL", "1"))

# =====================
# GLOBAL STATE
# =====================
running = True
LAST_PRICES = {}

# ======================================================
# SMART ADAPTIVE DELAY (SAMA PERSIS LOGIKA BACKFILL-MU)
# ======================================================
BASE_DELAY = 1.0
MAX_DELAY = 5.0
current_delay = BASE_DELAY

def smart_sleep():
    time.sleep(current_delay)

def adapt_delay(api_success=True):
    global current_delay
    if api_success:
        current_delay = max(0.3, current_delay * 0.85)
    else:
        current_delay = min(MAX_DELAY, current_delay * 1.7)

# ======================================================
# FETCH USING PRICEMULTI + SMART THROTTLING
# ======================================================
def fetch_prices_multi_smart(symbols, targets):
    attempt = 0

    while attempt < 5 and running:
        try:
            resp = requests.get(
                "https://min-api.cryptocompare.com/data/pricemulti",
                params={
                    "fsyms": ",".join(symbols),
                    "tsyms": ",".join(targets),
                    "api_key": API_KEY
                },
                timeout=10
            )

            data = resp.json()
            smart_sleep()     # adaptive delay

            # Kalau CryptoCompare balas error → adapt delay + retry
            if "Response" in data and data["Response"] == "Error":
                print("⚠️ Rate limit:", data.get("Message"))
                adapt_delay(False)
                attempt += 1
                time.sleep(min(5, 2 ** attempt))
                continue

            adapt_delay(True)
            return data

        except Exception as e:
            print(f"[Network error] retrying... {e}")
            attempt += 1
            time.sleep(min(5, 2 ** attempt))

    return None

# ======================================================
# TELEGRAM + PRICE CHANGE FUNCTION (TETAP)
# ======================================================
def send_telegram(msg):
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            data={"chat_id": CHAT_ID, "text": msg}
        )
    except:
        pass

def price_change(old, new):
    try:
        return ((new - old) / old) * 100
    except:
        return None

# ======================================================
# MAIN LOOP (TIDAK DIUBAH, HANYA SOURCE DATA DIUBAH)
# ======================================================
def main():
    global LAST_PRICES

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    print(f"SMART Producer (pricemulti + adaptive throttle) → Kafka: {TOPIC}")

    while running:
        timestamp = datetime.utcnow().isoformat() + "Z"

        # 🔥 FETCH 1x, UNTUK SEMUA SYMBOL
        api_data = fetch_prices_multi_smart(SYMBOLS, TARGET_CURRENCIES)

        if not api_data:
            print("❌ Tidak mendapatkan data API")
            time.sleep(INTERVAL)
            continue

        # Format respons:
        # { "BTC": {"USD": 42000, "IDR": 650000000}, "ETH": {...} }

        for sym in SYMBOLS:
            sym = sym.strip().upper()

            if sym not in api_data:
                print(f"[WARN] Symbol {sym} tidak ditemukan API")
                continue

            data = api_data[sym]  # {"USD":..., "IDR":...}

            # ============== HITUNG DIFFS (TIDAK DIUBAH) ==============
            diffs = {}
            if sym in LAST_PRICES:
                for cur in TARGET_CURRENCIES:
                    old = LAST_PRICES[sym].get(cur)
                    new = data.get(cur)
                    if old is not None and new is not None:
                        diffs[cur] = {
                            "selisih": new - old,
                            "persen": price_change(old, new)
                        }
            else:
                diffs = None

            LAST_PRICES[sym] = data.copy()

            # ============== TELEGRAM (TIDAK DIUBAH) ==============
            if diffs:
                for cur, d in diffs.items():
                    if d:
                        persen = d["persen"]
                        selisih = d["selisih"]
                        if abs(persen) >= 0.01:
                            msg = (
                                f"⚠ PERUBAHAN BESAR {sym} ({cur})\n"
                                f"{'📈 NAIK' if persen > 0 else '📉 TURUN'} "
                                f"{persen:.4f}% ({selisih:+.4f})"
                            )
                            send_telegram(msg)

            # ============== KIRIM KE KAFKA (TIDAK DIUBAH) ==============
            payload = {
                "timestamp": timestamp,
                "symbol": sym,
                "prices": data,
                "differences": diffs
            }

            producer.send(TOPIC, payload)
            print(f"Sent to Kafka: {sym} -> {data}")

        time.sleep(INTERVAL)

    producer.close()
    print("Producer stopped.")


# ==========================
# SIGNAL HANDLER
# ==========================
def stop(sig, frame):
    global running
    running = False
    print("Stopping gracefully...")

signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)

if __name__ == "__main__":
    main()
