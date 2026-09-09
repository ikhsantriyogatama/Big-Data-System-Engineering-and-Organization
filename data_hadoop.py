#!/usr/bin/env python3
"""
consumer_hdfs_vm.py
Kafka Consumer yang menulis data ke HDFS di VM
Dependencies:
  pip install kafka-python hdfs
"""
from kafka import KafkaConsumer
import json
from datetime import datetime
import os
import sys
import signal
from hdfs import InsecureClient

print("🚀 Starting HDFS Consumer: Kafka → HDFS (VM)")

# ==================== CONFIG ====================
KAFKA_BROKER = "192.168.118.117"
KAFKA_TOPIC = "cryptocompare"

# HADOOP VM CONFIG - GANTI DENGAN IP VM ANDA!
HADOOP_NAMENODE_URL = "http://192.168.118.113:9870"  # Ganti dengan IP VM Hadoop Anda
HADOOP_USER = "hadoop"  # User di VM Hadoop

# Generate unique consumer group ID
CONSUMER_GROUP = f'hdfs-consumer-{datetime.now().strftime("%Y%m%d%H%M%S")}'

print(f"📍 Kafka Broker: {KAFKA_BROKER}")
print(f"📍 Topic: {KAFKA_TOPIC}")
print(f"📍 Hadoop NameNode: {HADOOP_NAMENODE_URL}")

running = True

def graceful_exit(signum, frame):
    """Handle graceful shutdown"""
    global running
    print("\n[INFO] Stopping consumer gracefully...")
    running = False

signal.signal(signal.SIGINT, graceful_exit)
signal.signal(signal.SIGTERM, graceful_exit)

# ==================== TEST KAFKA CONNECTIVITY ====================
print("\n🔍 Testing Kafka connectivity...")

try:
    import socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(3)
    result = sock.connect_ex(('192.168.118.117', 9092))
    sock.close()
    if result == 0:
        print("✅ Kafka reachable (192.168.118.117:9092)")
    else:
        print("❌ Cannot reach Kafka (192.168.118.117:9092)")
        sys.exit(1)
except Exception as e:
    print(f"❌ Kafka connectivity test failed: {e}")
    sys.exit(1)

# ==================== TEST HADOOP CONNECTIVITY ====================
print(f"\n🔍 Testing Hadoop connectivity...")

try:
    # Test NameNode web UI
    import socket
    import urllib.parse
    
    parsed = urllib.parse.urlparse(HADOOP_NAMENODE_URL)
    hostname = parsed.hostname
    port = parsed.port or 9870
    
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(3)
    result = sock.connect_ex((hostname, port))
    sock.close()
    
    if result == 0:
        print(f"✅ Hadoop NameNode reachable ({hostname}:{port})")
    else:
        print(f"❌ Cannot reach Hadoop NameNode ({hostname}:{port})")
        print("💡 Tips:")
        print("   1. Check VM is running")
        print("   2. Check VM IP address")
        print("   3. Check Hadoop services: jps")
        sys.exit(1)
except Exception as e:
    print(f"❌ Hadoop connectivity test failed: {e}")
    sys.exit(1)

# ==================== KAFKA CONSUMER ====================
print(f"\n📡 Connecting to Kafka: {KAFKA_BROKER}")

try:
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER.split(","),
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',  # Baca dari awal topic
        enable_auto_commit=True,
        group_id=CONSUMER_GROUP,
        consumer_timeout_ms=1000,
        request_timeout_ms=30000,
        api_version_auto_timeout_ms=10000
    )
    print(f"✅ Connected to Kafka topic: {KAFKA_TOPIC}")
    print(f"📋 Consumer Group ID: {CONSUMER_GROUP}")
except Exception as e:
    print(f"❌ Failed to connect to Kafka: {e}")
    sys.exit(1)

# ==================== HDFS CLIENT SETUP ====================
print(f"\n🔧 Connecting to HDFS...")

try:
    hdfs_client = InsecureClient(HADOOP_NAMENODE_URL, user=HADOOP_USER)
    
    # Test connection by listing root
    hdfs_client.list('/')
    print(f"✅ Connected to HDFS as user '{HADOOP_USER}'")
    
    # Create directory if not exists
    hdfs_dir = '/data/crypto/raw'
    try:
        hdfs_client.makedirs(hdfs_dir)
        print(f"✅ HDFS directory ready: {hdfs_dir}")
    except:
        # Directory might already exist
        print(f"✅ HDFS directory exists: {hdfs_dir}")
        
except Exception as e:
    print(f"❌ Failed to connect to HDFS: {e}")
    print("\n💡 Troubleshooting:")
    print(f"   1. Verify NameNode URL: {HADOOP_NAMENODE_URL}")
    print(f"   2. Check Hadoop services in VM: jps")
    print(f"   3. Verify NameNode web UI accessible from browser")
    print(f"   4. Install hdfs library: pip install hdfs")
    sys.exit(1)

# ==================== HDFS BUFFER CONFIG ====================
buffer = []
BATCH_SIZE = 1000  # Jumlah records per file CSV
record_count = 0
error_count = 0

def write_to_hdfs(buffer_data, record_num):
    """Write buffered data to HDFS via HTTP"""
    global error_count
    
    filename = f"crypto_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    hdfs_path = f"/data/crypto/raw/{filename}"
    
    try:
        print(f"   📝 Writing {len(buffer_data)} records to HDFS...")
        
        # Prepare CSV content
        csv_content = "symbol,timestamp,price_usd,price_idr\n"
        csv_content += "".join(buffer_data)
        
        # Write to HDFS directly
        hdfs_client.write(hdfs_path, csv_content, encoding='utf-8', overwrite=True)
        
        print(f"   ✅ Uploaded to HDFS: {hdfs_path}")
        return True
        
    except Exception as e:
        print(f"   ⚠️ HDFS error: {e}")
        error_count += 1
        return False

# ==================== CONSUME MESSAGES ====================
print("\n🎯 Starting message consumption...")
print(f"💡 Reading from topic beginning (earliest offset)")
print(f"💡 Will process all existing and new messages")
print("=" * 70)

message_received = False
poll_count = 0

try:
    while running:
        # Poll for messages
        msg_pack = consumer.poll(timeout_ms=1000, max_records=10)
        poll_count += 1

        if not msg_pack:
            # No messages in this poll
            if poll_count % 10 == 0:  # Print every 10 seconds
                print(f"⏳ Waiting for messages... (polled {poll_count} times)")
                print(f"   💡 Ensure producer is actively sending data")
            continue

        # Process messages
        for topic_partition, messages in msg_pack.items():
            for message in messages:
                message_received = True
                data = message.value

                print(f"\n📨 Received message from partition {topic_partition.partition}")
                print(f"   Offset: {message.offset}")

                # Parse data
                symbol = data.get('symbol', 'UNKNOWN')
                timestamp_str = data.get('timestamp')

                # Extract prices
                prices = data.get('prices', {})
                price_usd = float(prices.get('USD', 0))
                price_idr = float(prices.get('IDR', 0))

                # Convert timestamp
                if timestamp_str:
                    timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
                else:
                    timestamp = datetime.now()

                print(f"✓ [{record_count + 1}] {symbol}: USD ${price_usd:,.2f} | IDR Rp{price_idr:,.0f}")

                # ==================== BUFFER FOR HDFS ====================
                csv_line = f"{symbol},{timestamp.isoformat()},{price_usd},{price_idr}\n"
                buffer.append(csv_line)
                record_count += 1

                # ==================== BATCH WRITE TO HDFS ====================
                if len(buffer) >= BATCH_SIZE:
                    if write_to_hdfs(buffer, record_count):
                        buffer = []  # Reset buffer only if successful
                    else:
                        buffer = []  # Reset anyway to avoid memory buildup

                print("-" * 70)

except KeyboardInterrupt:
    print("\n⚠️ Stopping consumer...")

except Exception as e:
    print(f"\n❌ Fatal error: {e}")
    import traceback
    traceback.print_exc()

finally:
    # Upload remaining buffer
    if buffer:
        print(f"\n📤 Uploading remaining {len(buffer)} records...")
        write_to_hdfs(buffer, record_count)

    try:
        consumer.close()
        print("✅ Consumer closed cleanly")
    except Exception as e:
        print(f"⚠️ Error closing consumer: {e}")

    if message_received:
        print(f"\n📊 Final Statistics:")
        print(f"   ✅ Processed: {record_count} messages")
        print(f"   ❌ Errors: {error_count}")
        print(f"✅ Consumer stopped successfully")
    else:
        print("\n⚠️ Stopped. No messages were received.")
        print("💡 Troubleshooting:")
        print("   1. Check if producer is running")
        print("   2. Verify producer is sending to topic 'cryptocompare'")
        print("   3. Check Kafka broker logs")