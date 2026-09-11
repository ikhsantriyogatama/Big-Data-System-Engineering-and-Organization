# 🚀 Real-Time Crypto Data Pipeline, Predictive Analytics & Distributed System

> **Rekayasa dan Organisasi Sistem Big Data**  
> End-to-end infrastructure for real-time cryptocurrency data ingestion, distributed storage, automated retraining, machine learning forecasting, and interactive monitoring.

---

## 📌 Project Overview

This project implements a scalable **Big Data Architecture** for real-time cryptocurrency tracking (`BTC`, `ETH`, `XRP`). The system captures live data streams via the CryptoCompare API, streams messages through **Apache Kafka**, persists data into **Apache Cassandra** and **Hadoop HDFS**, performs feature engineering and model training using **PySpark** & **scikit-learn / XGBoost**, and provides real-time model predictions and price movement alerts via a **Streamlit Dashboard** and **Telegram Bot**.

---

## 🏗 System Architecture

```mermaid
flowchart TD
    subgraph Ingestion["Data Sources & Ingestion"]
        API[CryptoCompare API] --> P1[producerfix.py<br/>Kafka Producer]
        API --> P2[notif.py<br/>Smart Producer & Telegram Bot]
        API --> BF[backfill.py<br/>Gap Backfill Engine]
    end

    subgraph Queue["Messaging Queue"]
        P1 --> Kafka[Apache Kafka Broker<br/>Topic: cryptocompare]
        P2 --> Kafka
        BF --> Kafka
    end

    subgraph Storage["Distributed Storage"]
        Kafka --> C1[consumerfix.py<br/>Cassandra Consumer]
        Kafka --> C2[data_hadoop.py<br/>HDFS Consumer]
        
        C1 --> Cass[(Apache Cassandra<br/>Keyspace: crypto)]
        C2 --> HDFS[(Hadoop HDFS<br/>/data/crypto/raw/)]
    end

    subgraph ML["Machine Learning & Processing"]
        Cass --> Spark[PySpark Analytics Engine]
        Spark --> TrainR[RidgeRegression.py<br/>Ridge Model]
        Spark --> TrainXGB[xgboost_local.py<br/>XGBoost Direction]
        Spark --> TrainLog[logisticregression.py<br/>Logistic Regression]
        Cass --> AR[autoretrain.py<br/>Automated Retraining Loop]
    end

    subgraph Viz["Visualization & Alerting"]
        P2 -. Alerts .-> TG[Telegram Channel / Bot]
        Cass --> App[app.py<br/>Streamlit Dashboard]
        TrainR -. Saved Models .-> App
        TrainXGB -. Saved Models .-> App
        TrainLog -. Saved Models .-> App
    end
```

---

## 📦 Project Structure & Component Guide

| File Name | Category | Description |
| :--- | :--- | :--- |
| [producerfix.py](file:///F:/KULIAH/SEMESTER%205/Rekayasa%20dan%20Organisasi%20Sistem%20Big%20Data/Tugas/projek/producerfix.py) | Ingestion | Ingests real-time prices for BTC, ETH, and XRP in USD/IDR from CryptoCompare and pushes JSON payloads to Kafka. |
| [notif.py](file:///F:/KULIAH/SEMESTER%205/Rekayasa%20dan%20Organisasi%20Sistem%20Big%20Data/Tugas/projek/notif.py) | Ingestion & Alerting | Smart adaptive producer with price delta calculation. Sends Telegram notifications upon detecting significant price changes. |
| [backfill.py](file:///F:/KULIAH/SEMESTER%205/Rekayasa%20dan%20Organisasi%20Sistem%20Big%20Data/Tugas/projek/backfill.py) | Data Engineering | Detects timestamp gaps in Cassandra against the target backfill window and fills missing historical minute data via API. |
| [consumerfix.py](file:///F:/KULIAH/SEMESTER%205/Rekayasa%20dan%20Organisasi%20Sistem%20Big%20Data/Tugas/projek/consumerfix.py) | Ingestion & Storage | Consumes messages from Kafka and persists records into Cassandra tables (`crypto.fix` batch table & `crypto.fix_streaming` TTL table). |
| [data_hadoop.py](file:///F:/KULIAH/SEMESTER%205/Rekayasa%20dan%20Organisasi%20Sistem%20Big%20Data/Tugas/projek/data_hadoop.py) | Ingestion & Storage | Consumes Kafka messages and writes micro-batches (CSV format) directly to Hadoop HDFS via WebHDFS API. |
| [RidgeRegression.py](file:///F:/KULIAH/SEMESTER%205/Rekayasa%20dan%20Organisasi%20Sistem%20Big%20Data/Tugas/projek/RidgeRegression.py) | Machine Learning | Trains a Ridge Regression model on historical price data using PySpark for continuous price value prediction. |
| [xgboost_local.py](file:///F:/KULIAH/SEMESTER%205/Rekayasa%20dan%20Organisasi%20Sistem%20Big%20Data/Tugas/projek/xgboost_local.py) | Machine Learning | Trains an XGBoost Binary Classifier with feature engineering to predict directional price movements (`UP` / `DOWN`). |
| [logisticregression.py](file:///F:/KULIAH/SEMESTER%205/Rekayasa%20dan%20Organisasi%20Sistem%20Big%20Data/Tugas/projek/logisticregression.py) | Machine Learning | Trains a Logistic Regression model to evaluate directional baseline accuracy. |
| [autoretrain.py](file:///F:/KULIAH/SEMESTER%205/Rekayasa%20dan%20Organisasi%20Sistem%20Big%20Data/Tugas/projek/autoretrain.py) | MLOps | Daemon process that continuously monitors Cassandra for new data timestamps and triggers model retraining every 2 minutes. |
| [app.py](file:///F:/KULIAH/SEMESTER%205/Rekayasa%20dan%20Organisasi%20Sistem%20Big%20Data/Tugas/projek/app.py) | Web Dashboard | Streamlit application featuring live price ticker cards, technical charts (Price vs MA), model selector, and predictions. |
| **`ProjectFinal_5_B.docx`** | Deliverable | Final written report detailing system design, experiments, performance analysis, and documentation. |
| **`ProjectFinal_5_B_Slide.pptx`**| Deliverable | Presentation slide deck for course evaluation. |

---

## 🛠 Technology Stack

- **Streaming Queue**: Apache Kafka
- **NoSQL Storage**: Apache Cassandra
- **Distributed File System**: Hadoop HDFS
- **Big Data Engine**: Apache Spark (PySpark)
- **Machine Learning**: XGBoost, Scikit-learn (Ridge, Logistic Regression)
- **Frontend / UI**: Streamlit, Matplotlib
- **Notification Services**: Telegram Bot API
- **Language & Libraries**: Python 3, `kafka-python`, `cassandra-driver`, `hdfs`, `joblib`, `pandas`, `numpy`

---

## ⚙️ Feature Engineering Pipeline

The machine learning models extract 12 key financial and technical indicators from raw price timestamp data:

1. **Lags 1–5**: Previous 5 step price values (`lag_1` to `lag_5`).
2. **Moving Averages**: 5-period MA (`ma_5`), 10-period MA (`ma_10`), and 20-period MA (`ma_20`).
3. **Volatility**: 5-period rolling standard deviation (`vol_5`).
4. **Returns**: 1-period percentage return (`return_1`), 5-period percentage return (`return_5`).
5. **Momentum**: 3-period price difference (`momentum_3`).
6. **Z-Score**: Normalized price standard deviation relative to 20-period moving average (`zscore`).

---

## 🚀 Execution & Setup Instructions

### 1. Prerequisites & Environment Setup
Ensure Apache Kafka, Apache Cassandra, and Hadoop HDFS services are active and accessible over the network.

Install the required Python dependencies:
```bash
pip install kafka-python cassandra-driver hdfs pyspark pandas numpy scikit-learn xgboost streamlit matplotlib requests joblib
```

### 2. Ingestion & Storage Pipeline
Run the Kafka producers and consumers in separate terminal sessions:
```bash
# 1. Start Ingestion Producers
python producerfix.py
python notif.py

# 2. Start Storage Consumers
python consumerfix.py
python data_hadoop.py
```

### 3. Backfill Data (Optional)
To automatically detect missing historical data in Cassandra and backfill:
```bash
python backfill.py
```

### 4. Model Training & Auto-Retraining
Train the ML models and launch the automated retraining daemon:
```bash
# Model training scripts
python RidgeRegression.py
python xgboost_local.py
python logisticregression.py

# Auto-retraining daemon
python autoretrain.py
```

### 5. Launch Live Dashboard
Run the Streamlit web dashboard:
```bash
streamlit run app.py
```

---

## 📊 Dashboard Features

- **Live Ticker Cards**: Real-time pricing for BTC/USD, ETH/USD, and XRP/USD with dynamic color indicators for price deltas.
- **Interactive Model Selection**: Seamless toggle between Ridge Regression, XGBoost, and Logistic Regression models.
- **Directional Signals**: Real-time `UP` (📈) / `DOWN` (📉) trade signal indicator based on ML inferences.
- **Moving Average Trends**: Visual comparison of price trends against MA5 and MA10 indicators.
