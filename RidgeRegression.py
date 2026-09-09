#!/usr/bin/env python3
from pyspark.sql import SparkSession
import pandas as pd
import numpy as np
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score
import joblib

spark = SparkSession.builder \
    .appName("RidgeCrypto") \
    .config("spark.cassandra.connection.host", "10.200.210.80") \
    .config("spark.jars.packages", "com.datastax.spark:spark-cassandra-connector_2.11:2.4.3") \
    .getOrCreate()

# Load batch + streaming
df_batch = spark.read.format("org.apache.spark.sql.cassandra") \
    .options(table="fix", keyspace="crypto").load()
df_stream = spark.read.format("org.apache.spark.sql.cassandra") \
    .options(table="fix_streaming", keyspace="crypto").load()

df = df_batch.unionByName(df_stream).dropDuplicates(["symbol", "timestamp"])
df = df.toPandas().sort_values("timestamp").reset_index(drop=True)

# ============================
# FEATURE ENGINEERING
# ============================
for i in range(1, 6):
    df[f"lag_{i}"] = df["price"].shift(i)

df["ma_5"] = df["price"].rolling(5).mean()
df["ma_10"] = df["price"].rolling(10).mean()
df["vol_5"] = df["price"].rolling(5).std()
df["return_1"] = df["price"].pct_change()
df["return_5"] = df["price"].pct_change(periods=5)
df["momentum_3"] = df["price"] - df["price"].shift(3)
df["zscore"] = (df["price"] - df["price"].rolling(20).mean()) / df["price"].rolling(20).std()

df = df.dropna().reset_index(drop=True)

feature_cols = [
    "lag_1","lag_2","lag_3","lag_4","lag_5",
    "ma_5","ma_10","vol_5",
    "return_1","return_5",
    "momentum_3","zscore"
]

X = df[feature_cols].values
y = df["price"].values

# 80% train
split = int(len(X)*0.8)
X_train, X_test = X[:split], X[split:]
y_train, y_test = y[:split], y[split:]

# ============================
# TRAIN RIDGE (anti overfit)
# ============================
model = Ridge(alpha=0.7)
model.fit(X_train, y_train)

joblib.dump(model, "ridge_crypto.pkl")
print("Model saved: ridge_crypto.pkl")

# Evaluation
y_pred = model.predict(X_test)
print("RMSE:", np.sqrt(mean_squared_error(y_test, y_pred)))
print("MAE: ", mean_absolute_error(y_test, y_pred))
print("R2: ", r2_score(y_test, y_pred))

spark.stop()
