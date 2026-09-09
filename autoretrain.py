#!/usr/bin/env python3
import time
import pandas as pd
import numpy as np
import joblib
from pyspark.sql import SparkSession
from sklearn.linear_model import Ridge, LinearRegression
from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score

LAST_TS = None   # menyimpan timestamp terbaru sebelumnya

def get_latest_timestamp(spark):
    """Cek timestamp terbaru dari Cassandra (sangat ringan)."""
    df = spark.read \
        .format("org.apache.spark.sql.cassandra") \
        .options(table="fix", keyspace="crypto") \
        .load()

    latest_row = df.select("timestamp").orderBy(df.timestamp.desc()).limit(1).collect()
    if not latest_row:
        return None
    return latest_row[0]["timestamp"]


def retrain_models():
    global LAST_TS

    spark = SparkSession.builder \
        .appName("AutoRetrain_Ridge_Linear") \
        .config("spark.cassandra.connection.host", "192.168.118.13") \
        .config("spark.jars.packages", "com.datastax.spark:spark-cassandra-connector_2.11:2.4.3") \
        .getOrCreate()

    # ==============================
    # CEK TIMESTAMP TERBARU
    # ==============================
    latest_ts = get_latest_timestamp(spark)

    if latest_ts == LAST_TS:
        print("⏳ Tidak ada data baru. Skip retrain.\n")
        spark.stop()
        return

    print(f"🔥 Data baru terdeteksi! Retrain model... (TS lama = {LAST_TS}, TS baru = {latest_ts})")

    LAST_TS = latest_ts   # update ts terbaru

    # ==============================
    # LOAD DATA UNTUK RETRAIN
    # ==============================
    df_batch = spark.read.format("org.apache.spark.sql.cassandra") \
        .options(table="fix", keyspace="crypto").load()

    df_stream = spark.read.format("org.apache.spark.sql.cassandra") \
        .options(table="fix_streaming", keyspace="crypto").load()

    df = df_batch.unionByName(df_stream).dropDuplicates(["symbol", "timestamp"])
    pdf = df.toPandas().sort_values("timestamp").reset_index(drop=True)

    # ==============================
    # FEATURE ENGINEERING
    # ==============================
    for i in range(1, 6):
        pdf[f"lag_{i}"] = pdf["price"].shift(i)

    pdf["ma_5"] = pdf["price"].rolling(5).mean()
    pdf["ma_10"] = pdf["price"].rolling(10).mean()
    pdf["vol_5"] = pdf["price"].rolling(5).std()
    pdf["return_1"] = pdf["price"].pct_change()
    pdf["return_5"] = pdf["price"].pct_change(5)
    pdf["momentum_3"] = pdf["price"] - pdf["price"].shift(3)
    pdf["zscore"] = (pdf["price"] - pdf["price"].rolling(20).mean()) / pdf["price"].rolling(20).std()

    pdf = pdf.dropna().reset_index(drop=True)

    feature_cols = [
        "lag_1","lag_2","lag_3","lag_4","lag_5",
        "ma_5","ma_10","vol_5",
        "return_1","return_5",
        "momentum_3","zscore"
    ]

    X = pdf[feature_cols].values
    y = pdf["price"].values

    split = int(len(X)*0.8)
    X_train, X_test = X[:split], X[split:]
    y_train, y_test = y[:split], y[split:]

    # ==============================
    # MODEL 1 — RIDGE
    # ==============================
    ridge = Ridge(alpha=0.7)
    ridge.fit(X_train, y_train)
    joblib.dump(ridge, "ridge_crypto.pkl")
    print("✔ Model Ridge disimpan.")

    # ==============================
    # MODEL 2 — LINEAR REGRESSION
    # ==============================
    model2 = LinearRegression()
    model2.fit(X_train, y_train)
    joblib.dump(model2, "model2.pkl")
    print("✔ Model2 disimpan.")

    spark.stop()
    print("🔥 Retrain selesai!\n")


# LOOP UTAMA (WINDOW 2 MENIT)
print("🚀 Auto retrain dimulai...")
while True:
    retrain_models()
    time.sleep(120)  # 2 menit

