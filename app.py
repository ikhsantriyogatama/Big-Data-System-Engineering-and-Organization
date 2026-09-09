#!/usr/bin/env python3
import os
import sys
import time
import requests
import joblib
import numpy as np
import pandas as pd
import streamlit as st
import matplotlib.pyplot as plt
from datetime import datetime, timedelta
from pyspark.sql import SparkSession

# ============================================
# PAGE TITLE
# ============================================
st.set_page_config(page_title="Crypto Dashboard", layout="wide")
st.title("Real-Time Crypto Prediction Dashboard")

API_BASE = "https://min-api.cryptocompare.com/data/price"
SYMBOLS_TARGET = ["BTC", "ETH", "XRP"]

plt.style.use("seaborn-darkgrid")

# =====================================================
# REAL-TIME PRICE SAFE FETCH (JANGAN DIUBAH)
# =====================================================
def safe_get_live_price(symbol, timeout=3):
    try:
        resp = requests.get(f"{API_BASE}?fsym={symbol}&tsyms=USD", timeout=timeout)
        data = resp.json()
        usd = data.get("USD")
        return float(usd) if usd is not None else None
    except:
        return None

if "prev_live_prices" not in st.session_state:
    st.session_state.prev_live_prices = {s: 0.0 for s in SYMBOLS_TARGET}

# =====================================================
# LIVE PRICE DISPLAY (JANGAN DIUBAH)
# =====================================================
price_box = st.empty()
time_box = st.empty()

def update_live_prices():
    with price_box.container():
        cols = st.columns(len(SYMBOLS_TARGET))
        for idx, sym in enumerate(SYMBOLS_TARGET):
            price_now = safe_get_live_price(sym)
            prev = st.session_state.prev_live_prices.get(sym, 0.0)

            if price_now is None:
                price_now = prev
                diff = pct = 0.0
            else:
                diff = price_now - prev
                pct = (diff / prev * 100) if prev > 0 else 0
                st.session_state.prev_live_prices[sym] = price_now

            if diff > 0:
                color, arrow = "#28a745", "▲"
            elif diff < 0:
                color, arrow = "#dc3545", "▼"
            else:
                color, arrow = "#6c757d", "●"

            html = f"""
            <div style="background:{color}; padding:18px; border-radius:12px; text-align:center;">
                <div style="color:white; font-size:18px; font-weight:700;">{sym}/USD {arrow}</div>
                <div style="color:white; font-size:34px; font-weight:800;">${price_now:,.2f}</div>
                <div style="color:white; opacity:0.9;">{diff:+.4f} ({pct:+.3f}%)</div>
            </div>
            """
            cols[idx].markdown(html, unsafe_allow_html=True)

    time_box.caption(f"Update: {datetime.now().strftime('%H:%M:%S')}")

update_live_prices()
st.markdown("---")

# =====================================================
# SPARK SESSION (JANGAN DIUBAH)
# =====================================================
@st.cache_resource
def spark_session():
    return SparkSession.builder \
        .appName("CryptoStreamlit") \
        .config("spark.cassandra.connection.host", "192.168.1.71") \
        .config("spark.jars.packages", "com.datastax.spark:spark-cassandra-connector_2.11:2.4.3") \
        .getOrCreate()

spark = spark_session()

# =====================================================
# LOAD & CLEAN DATA (JANGAN DIUBAH)
# =====================================================
@st.cache_data(ttl=120)
def load_price_data():
    df = spark.read.format("org.apache.spark.sql.cassandra") \
        .options(table="fix", keyspace="crypto").load()
    pdf = df.toPandas()
    pdf = pdf.sort_values("timestamp").reset_index(drop=True)
    return pdf

raw_df = load_price_data()

def clean_price_data(df):
    df = df.copy()
    df = df[(df["price"] > 10) & (df["price"] < 100000)]
    df["pct"] = df["price"].pct_change().abs()
    df = df[df["pct"] < 0.2]
    df = df.drop(columns=["pct"])
    return df.dropna().reset_index(drop=True)

clean_df = clean_price_data(raw_df)

# =====================================================
# FEATURE ENGINEERING (JANGAN DIUBAH)
# =====================================================
def add_features(df):
    df = df.copy()
    for i in range(1, 6):
        df[f"lag_{i}"] = df["price"].shift(i)

    df["ma_5"] = df["price"].rolling(5).mean()
    df["ma_10"] = df["price"].rolling(10).mean()
    df["vol_5"] = df["price"].rolling(5).std()
    df["return_1"] = df["price"].pct_change()
    df["return_5"] = df["price"].pct_change(5)
    df["momentum_3"] = df["price"] - df["price"].shift(3)
    df["ma_20"] = df["price"].rolling(20).mean()
    df["std_20"] = df["price"].rolling(20).std()
    df["zscore"] = (df["price"] - df["ma_20"]) / df["std_20"]
    return df.dropna().reset_index(drop=True)

df = add_features(clean_df)

symbol_list = df["symbol"].unique()
selected_symbol = st.selectbox("Pilih Cryptocurrency", symbol_list)

fdf = df[df["symbol"] == selected_symbol].copy()
fdf["timestamp"] = pd.to_datetime(fdf["timestamp"])

# =====================================================
# MODEL SELECTOR (3 MODEL)
# =====================================================
st.subheader("Pilih Model Prediksi")

if "model_choice" not in st.session_state:
    st.session_state.model_choice = 1

c1, c2, c3 = st.columns(3)

with c1:
    if st.button("Model 1 – Ridge"):
        st.session_state.model_choice = 1
with c2:
    if st.button("Model 2 – XGBoost"):
        st.session_state.model_choice = 2
with c3:
    if st.button("Model 3 – Logistic"):
        st.session_state.model_choice = 3

if st.session_state.model_choice == 1:
    model_name = "ridge_crypto.pkl"
    model_type = "regression"
elif st.session_state.model_choice == 2:
    model_name = "xgboost_model.pkl"
    scaler_name = "xgboost_scaler.pkl"   # FIX
    model_type = "direction"
else:
    model_name = "logistic.pkl"
    model_type = "direction"

st.info(f"Model aktif: **{model_name}**")
model = joblib.load(model_name)

if model_type == "direction" and st.session_state.model_choice == 2:
    scaler = joblib.load(scaler_name)   # FIX

# =====================================================
# FITUR INPUT MODEL
# =====================================================
feature_cols = [
    "lag_1","lag_2","lag_3","lag_4","lag_5",
    "ma_5","ma_10","vol_5",
    "return_1","return_5",
    "momentum_3","zscore"
]

# =====================================================
# PREDIKSI (FIX UTAMA, TANPA UBAH STRUKTUR)
# =====================================================
X_input = fdf[feature_cols].values

if model_type == "direction" and st.session_state.model_choice == 2:
    X_input = scaler.transform(X_input)   # FIX

if model_type == "regression":
    fdf["prediksi"] = model.predict(X_input)
else:
    preds = model.predict(X_input)
    fdf["prediksi"] = np.where(preds == 1, "UP", "DOWN")

# =====================================================
# SINYAL ARAH
# =====================================================
if model_type == "direction":
    last_signal = fdf["prediksi"].iloc[-1]
    if last_signal == "UP":
        st.success("📈 Sinyal NAIK (UP)")
    else:
        st.error("📉 Sinyal TURUN (DOWN)")

# =====================================================
# CHART PRICE VS MA (MEMANG TIDAK TERGANTUNG MODEL)
# =====================================================
st.subheader(f"Price vs MA — {selected_symbol}")

fig_ma, ax_ma = plt.subplots(figsize=(14, 5))
ax_ma.plot(fdf["timestamp"], fdf["price"], label="Harga", linewidth=2)
ax_ma.plot(fdf["timestamp"], fdf["ma_5"], label="MA 5")
ax_ma.plot(fdf["timestamp"], fdf["ma_10"], label="MA 10")
ax_ma.legend()
ax_ma.grid(True, alpha=0.5)
st.pyplot(fig_ma)

# =====================================================
# AUTO REFRESH
# =====================================================
time.sleep(1)
st.experimental_rerun()
