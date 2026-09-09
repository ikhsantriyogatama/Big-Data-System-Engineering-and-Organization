#!/usr/bin/env python3
from pyspark.sql import SparkSession
import pandas as pd
import numpy as np
import joblib
import matplotlib.pyplot as plt

from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import (
    accuracy_score,
    precision_score,
    recall_score,
    f1_score,
    confusion_matrix,
    classification_report
)

# =========================================================
# CONFIG
# =========================================================
FORECAST_HORIZON = 1   # t → t+1 (direction)
RANDOM_STATE = 42

# =========================================================
# 1. SparkSession (SAMA PERSIS)
# =========================================================
spark = SparkSession.builder \
    .appName("Train_Logistic_Direction") \
    .config("spark.cassandra.connection.host", "192.168.110.244") \
    .config("spark.jars.packages", "com.datastax.spark:spark-cassandra-connector_2.11:2.4.3") \
    .getOrCreate()

# =========================================================
# 2. Load Data dari Cassandra (SAMA)
# =========================================================
df = spark.read \
    .format("org.apache.spark.sql.cassandra") \
    .options(table="fix", keyspace="crypto") \
    .load()

print("Jumlah baris data:", df.count())

pdf = df.toPandas() \
    .sort_values("timestamp") \
    .reset_index(drop=True)

# =========================================================
# 3. FEATURE ENGINEERING (ANTI LEAKAGE – SAMA)
# =========================================================
pdf["lag_1"] = pdf["price"].shift(1)
pdf["lag_2"] = pdf["price"].shift(2)
pdf["lag_3"] = pdf["price"].shift(3)
pdf["lag_4"] = pdf["price"].shift(4)
pdf["lag_5"] = pdf["price"].shift(5)

pdf["ma_5"]  = pdf["price"].shift(1).rolling(5).mean()
pdf["ma_10"] = pdf["price"].shift(1).rolling(10).mean()
pdf["vol_5"] = pdf["price"].shift(1).rolling(5).std()

pdf["return_1"] = pdf["price"].pct_change().shift(1)
pdf["return_5"] = pdf["price"].pct_change(5).shift(1)

pdf["momentum_3"] = pdf["price"].shift(1) - pdf["price"].shift(4)

pdf["ma_20"]  = pdf["price"].shift(1).rolling(20).mean()
pdf["std_20"] = pdf["price"].shift(1).rolling(20).std()
pdf["zscore"] = (pdf["price"].shift(1) - pdf["ma_20"]) / pdf["std_20"]

# =========================================================
# 4. TARGET = DIRECTION (SAMA)
# =========================================================
future_return = (
    pdf["price"].shift(-FORECAST_HORIZON) - pdf["price"]
) / pdf["price"]

pdf["target"] = (future_return > 0).astype(int)

pdf = pdf.dropna().reset_index(drop=True)

feature_cols = [
    "lag_1","lag_2","lag_3","lag_4","lag_5",
    "ma_5","ma_10","vol_5",
    "return_1","return_5",
    "momentum_3","zscore"
]

X = pdf[feature_cols].values
y = pdf["target"].values

# =========================================================
# 5. SCALING (SAMA)
# =========================================================
scaler = StandardScaler()
X = scaler.fit_transform(X)

# =========================================================
# 6. TIME SERIES SPLIT (80/20 – SAMA)
# =========================================================
train_size = int(len(X) * 0.8)

X_train, X_test = X[:train_size], X[train_size:]
y_train, y_test = y[:train_size], y[train_size:]

# =========================================================
# 7. TRAIN LOGISTIC REGRESSION (CEPAT)
# =========================================================
model = LogisticRegression(
    max_iter=1000,
    random_state=RANDOM_STATE,
    n_jobs=-1
)

model.fit(X_train, y_train)

y_pred = model.predict(X_test)

# =========================================================
# 8. METRICS
# =========================================================
acc  = accuracy_score(y_test, y_pred)
prec = precision_score(y_test, y_pred)
rec  = recall_score(y_test, y_pred)
f1   = f1_score(y_test, y_pred)

print("\n=== Evaluasi (Logistic Regression – Direction UP/DOWN) ===")
print(f"Accuracy  : {acc*100:.2f}%")
print(f"Precision : {prec:.4f}")
print(f"Recall    : {rec:.4f}")
print(f"F1-score  : {f1:.4f}")

print("\nClassification Report:")
print(classification_report(y_test, y_pred, target_names=["DOWN", "UP"]))

# =========================================================
# 9. SAVE MODEL
# =========================================================
joblib.dump(model, "logistic.pkl")
joblib.dump(scaler, "logistic_scaler.pkl")

print("\n🟢 logistic.pkl & scaler BERHASIL DISIMPAN")

# =========================================================
# 10. CONFUSION MATRIX (VISUAL)
# =========================================================
cm = confusion_matrix(y_test, y_pred)

plt.figure(figsize=(5,4))
plt.imshow(cm, cmap="Blues")
plt.title("Confusion Matrix – Logistic Direction")
plt.xticks([0,1], ["DOWN","UP"])
plt.yticks([0,1], ["DOWN","UP"])

for i in range(2):
    for j in range(2):
        plt.text(j, i, cm[i, j], ha="center", va="center")

plt.xlabel("Predicted")
plt.ylabel("Actual")
plt.tight_layout()
plt.show()

spark.stop()
print("\nSELESAI TRAINING (LOGISTIC DIRECTION) 🟢")
