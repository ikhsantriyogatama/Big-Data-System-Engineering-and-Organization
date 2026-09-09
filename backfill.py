#!/usr/bin/env python3
"""
smart_backfill_fixed.py

Perbaikan terhadap backfill sebelumnya:
- membaca timestamp Cassandra dengan aman (Row.attribute atau Row[0])
- mendeteksi gap sampai NOW setiap run
- fetch API mundur sampai start_ts (batch safe)
- adaptive throttling + exponential backoff on errors
- robust terhadap message "rate limit"
- menghitung grand total records sent
"""
import os
import json
import signal
import time
from datetime import datetime, timedelta, timezone
import requests
from kafka import KafkaProducer
from cassandra.cluster import Cluster

# ==========================
# CONFIG (HANYA BAGIAN INI DISESUAIKAN)
# ==========================

# >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
# GANTI IP TEMANMU DI SINI
CASSANDRA_IP = os.getenv("CASSANDRA_IP", "192.168.118.113")
KAFKA_BROKER  = os.getenv("KAFKA_BROKER", "192.168.118.117:9092")
# <<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "cryptocompare")

API_KEY = os.getenv("CRYPTOCOMPARE_API_KEY",
                    "254196fe1c870c4c398fa1da4c6e93262de6c16a8f9db738c27236db7c2bbb73")

API_URL = "https://min-api.cryptocompare.com/data/v2/histominute"

TABLE_FIX = os.getenv("CASSANDRA_TABLE", "fix")
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "crypto")

SYMBOLS = os.getenv("SYMBOLS", "BTC,ETH,XRP").split(",")
SYMBOLS = [s.strip().upper() for s in SYMBOLS]

MAX_LIMIT = 2000
BACKFILL_DAYS = int(os.getenv("BACKFILL_DAYS", "10"))
GAP_THRESHOLD_MINUTES = int(os.getenv("GAP_THRESHOLD_MINUTES", "2"))

running = True

# ============================================
# SMART DELAY CONTROLLER
# ============================================
BASE_DELAY = float(os.getenv("BASE_DELAY", "1.0"))
MAX_DELAY = float(os.getenv("MAX_DELAY", "5.0"))
current_delay = BASE_DELAY

def smart_sleep():
    global current_delay
    time.sleep(current_delay)

def adapt_delay(api_success=True):
    global current_delay
    if api_success:
        current_delay = max(0.5, current_delay * 0.85)
    else:
        current_delay = min(MAX_DELAY, current_delay * 1.6)

# ============================================
# SIGNAL HANDLER
# ============================================
def stop(sig, frame):
    global running
    running = False
    print("[SIG] Stopping gracefully...")

signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)

# ============================================
# API helper
# ============================================
def api_fetch(symbol, to_ts, limit=MAX_LIMIT, retries=5):
    global current_delay
    params = {
        "fsym": symbol,
        "tsym": "USD",
        "toTs": int(to_ts),
        "limit": int(limit),
        "api_key": API_KEY
    }

    attempt = 0
    while attempt < retries and running:
        try:
            r = requests.get(API_URL, params=params, timeout=30)
            smart_sleep()
            data = r.json()

            if isinstance(data, dict) and data.get("Response") == "Error":
                msg = data.get("Message", "")
                print(f"    [API ERROR] {msg}")
                adapt_delay(False)

                if "rate" in msg.lower():
                    print("    [API] Rate limit detected, sleeping longer...")
                    time.sleep(min(30, current_delay * 4))

                attempt += 1
                continue

            adapt_delay(True)
            return data.get("Data", {}).get("Data", [])
        except requests.exceptions.RequestException as e:
            wait_time = min(60, 2 ** attempt)
            print(f"    [NETWORK ERROR] {e}. Retrying in {wait_time}s...")
            time.sleep(wait_time)
            attempt += 1
        except Exception as e:
            print(f"    [UNEXPECTED ERROR] {e}")
            time.sleep(2)
            attempt += 1

    print("    [FAIL] API unreachable after retries")
    return None

# ============================================
# RANGE FETCHER
# ============================================
def fetch_historical_range(symbol, start_ts, end_ts):
    print(f"  [API] Fetching {symbol} from {datetime.fromtimestamp(start_ts, tz=timezone.utc)} "
          f"to {datetime.fromtimestamp(end_ts, tz=timezone.utc)}")
    result = []
    current_to_ts = end_ts

    while current_to_ts >= start_ts and running:
        batch = api_fetch(symbol, current_to_ts)
        if batch is None:
            print("    [API] Batch is None, break fetching.")
            break

        if not isinstance(batch, list) or len(batch) == 0:
            print("    [API] Empty batch received.")
            break

        times = [int(item.get("time")) for item in batch if "time" in item]
        if not times:
            print("    [API] No timestamps in batch, break.")
            break

        min_time = min(times)
        max_time = max(times)

        added = 0
        for row in batch:
            ts = int(row.get("time"))
            if start_ts <= ts <= end_ts:
                dt = datetime.fromtimestamp(ts, tz=timezone.utc)
                payload = {
                    "timestamp": dt.isoformat().replace("+00:00", "Z"),
                    "symbol": symbol,
                    "prices": {
                        "USD": float(row.get("close", 0.0)),
                        "IDR": float(row.get("close", 0.0)) * 16000.0
                    }
                }
                result.append(payload)
                added += 1

        print(f"    → Batch fetched times {datetime.fromtimestamp(min_time, tz=timezone.utc)} "
              f"to {datetime.fromtimestamp(max_time, tz=timezone.utc)} ; added {added} rows")

        if min_time <= start_ts:
            break

        current_to_ts = min_time - 1

    result_sorted = sorted(result, key=lambda x: x["timestamp"])
    print(f"  [API] Total fetched: {len(result_sorted)}")
    return result_sorted

# ============================================
# GAP MERGER
# ============================================
def merge_gaps(gaps):
    if not gaps:
        return []
    gaps_sorted = sorted(gaps, key=lambda x: x[0])
    merged = [gaps_sorted[0]]
    for cur in gaps_sorted[1:]:
        last_start, last_end = merged[-1]
        cur_start, cur_end = cur
        if (cur_start - last_end).total_seconds() <= 120:
            merged[-1] = (last_start, max(last_end, cur_end))
        else:
            merged.append(cur)
    return merged

# ============================================
# TIMESTAMP EXTRACTOR
# ============================================
def extract_timestamps_from_rows(rows):
    timestamps = []
    for row in rows:
        try:
            if hasattr(row, "timestamp"):
                ts = row.timestamp
            else:
                ts = row[0]
            if ts is None:
                continue

            if isinstance(ts, datetime):
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                else:
                    ts = ts.astimezone(timezone.utc)
                ts = ts.replace(second=0, microsecond=0)
                timestamps.append(ts)
            else:
                try:
                    ts_val = int(ts)
                    dt = datetime.fromtimestamp(ts_val, tz=timezone.utc)
                    dt = dt.replace(second=0, microsecond=0)
                    timestamps.append(dt)
                except Exception:
                    continue
        except Exception:
            continue
    return sorted(list(set(timestamps)))

# ============================================
# MAIN BACKFILL
# ============================================
def main():
    global running
    print("SMART BACKFILL FIXED — start")
    print(f"Symbols: {SYMBOLS} | Backfill days: {BACKFILL_DAYS}")

    try:
        cluster = Cluster([CASSANDRA_IP])
        session = cluster.connect(KEYSPACE)
        print("[OK] Connected to Cassandra")
    except Exception as e:
        print(f"[ERROR] Cannot connect to Cassandra: {e}")
        return

    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            retries=5
        )
        print("[OK] Connected to Kafka")
    except Exception as e:
        print(f"[ERROR] Cannot connect to Kafka: {e}")
        session.shutdown()
        cluster.shutdown()
        return

    grand_total_sent = 0
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    backfill_start = now - timedelta(days=BACKFILL_DAYS)
    print(f"[INFO] Now: {now.isoformat()} | Backfill window start: {backfill_start.isoformat()}")

    for symbol in SYMBOLS:
        if not running:
            break
        symbol = symbol.strip().upper()
        print("\n" + "="*70)
        print(f"[{symbol}] Analyze existing timestamps...")
        print("="*70)

        try:
            rows = session.execute(f"SELECT timestamp FROM {TABLE_FIX} WHERE symbol=%s", (symbol,))
            timestamps = extract_timestamps_from_rows(rows)
        except Exception as e:
            print(f"  [ERROR] Failed to query Cassandra timestamps: {e}")
            timestamps = []

        if not timestamps:
            print("  [INFO] No existing timestamp in table for this symbol.")
            gaps = [(backfill_start, now)]
        else:
            in_range = [t for t in timestamps if t >= backfill_start]
            if not in_range:
                print("  [INFO] Symbol has data but none within backfill window; will backfill full window.")
                gaps = [(backfill_start, now)]
            else:
                gaps = []
                first = in_range[0]
                if (first - backfill_start).total_seconds() / 60 > GAP_THRESHOLD_MINUTES:
                    gaps.append((backfill_start, first - timedelta(minutes=1)))

                for i in range(len(in_range) - 1):
                    curr = in_range[i]
                    nxt = in_range[i + 1]
                    diff_min = (nxt - curr).total_seconds() / 60
                    if diff_min > GAP_THRESHOLD_MINUTES:
                        gaps.append((curr + timedelta(minutes=1), nxt - timedelta(minutes=1)))

                last = in_range[-1]
                diff_to_now_min = (now - last).total_seconds() / 60
                if diff_to_now_min > GAP_THRESHOLD_MINUTES:
                    gaps.append((last + timedelta(minutes=1), now))

        gaps = merge_gaps(gaps)
        print(f"  [INFO] Total merged gaps to fill for {symbol}: {len(gaps)}")
        for gi, (gs, ge) in enumerate(gaps, 1):
            print(f"    Gap {gi}: {gs.isoformat()} -> {ge.isoformat()} (minutes {(ge - gs).total_seconds()/60:.0f})")

        total_sent_for_symbol = 0

        for idx, (gap_start, gap_end) in enumerate(gaps, 1):
            if not running:
                break
            print(f"\n  [BACKFILL {idx}/{len(gaps)}] {symbol} {gap_start} → {gap_end}")

            start_ts_unix = int(gap_start.timestamp())
            end_ts_unix = int(gap_end.timestamp())

            fetched = fetch_historical_range(symbol, start_ts_unix, end_ts_unix)

            if not fetched:
                print("  [SKIP] No data fetched for this gap.")
                continue

            batch_buffer = []
            BATCH_SIZE = 200

            for rec in fetched:
                batch_buffer.append(rec)
                if len(batch_buffer) >= BATCH_SIZE:
                    for item in batch_buffer:
                        try:
                            producer.send(KAFKA_TOPIC, value=item)
                        except Exception as e:
                            print(f"    [KAFKA SEND ERROR] {e}")
                    producer.flush()
                    total_sent_for_symbol += len(batch_buffer)
                    grand_total_sent += len(batch_buffer)
                    batch_buffer = []

            if batch_buffer:
                for item in batch_buffer:
                    try:
                        producer.send(KAFKA_TOPIC, value=item)
                    except Exception as e:
                        print(f"    [KAFKA SEND ERROR] {e}")
                producer.flush()
                total_sent_for_symbol += len(batch_buffer)
                grand_total_sent += len(batch_buffer)

            print(f"  [DONE] After gap {idx} sent total {total_sent_for_symbol} records for {symbol}")

        print(f"\n[SUMMARY] Symbol {symbol} — total sent: {total_sent_for_symbol}")

    print("\n==========================================")
    print("SMART BACKFILL COMPLETE")
    print("Grand total sent:", grand_total_sent)
    print("==========================================")

    try:
        producer.close()
    except Exception:
        pass
    try:
        session.shutdown()
        cluster.shutdown()
    except Exception:
        pass

if __name__ == "__main__":
    main()
