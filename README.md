
# 🔍 AIOps approach for observability of IT and Telecoms Operations: Intelligent detection anomalies by multi-source correlation

![Python](https://img.shields.io/badge/Python-3.10+-blue.svg)
![Scikit-Learn](https://img.shields.io/badge/Scikit--Learn-Isolation%20Forest-orange.svg)
![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-Collector-purple.svg)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-black.svg)
![ClickHouse](https://img.shields.io/badge/ClickHouse-Data%20Lakehouse-yellow.svg)
![Grafana](https://img.shields.io/badge/Grafana-Observability-F46800.svg)

## 📌 Project Overview

Modern IT and telecom infrastructures generate massive volumes of telemetry data. Traditional monitoring approaches—often siloed and reliant on static thresholds—struggle to detect gradual performance drifts and trigger severe **Alert Fatigue**, driving up Mean Time to Resolution (**MTTR**).

Developed as part of a **Master's Thesis in Data Science & Artificial Intelligence** (Université Mundiapolis), this project implements a **modular five-layer AIOps architecture** tailored for database servers (**MySQL**), combining:
1. **Unified Telemetry Ingestion** (system/DBMS metrics + error logs and slow query logs).
2. **Unsupervised Anomaly Detection** using *Isolation Forest* with statistical threshold calibration.
3. **Delayed Temporal Correlation** to automatically identify probable root causes (**RCA**).

---

## 🏗️ Technical Architecture (5 Layers)
<img width="676" height="385" alt="Screenshot 2026-12-06 234335" src="https://github.com/user-attachments/assets/3a2429e0-f5b2-43a7-9812-326bea3b90fc" />

| Layer | Technology | Role in the Pipeline |
| :--- | :--- | :--- |
| **1. Collection & Standardization** | **OpenTelemetry Collector** | Unified ingestion (`mysql`, `hostmetrics`, `filelog` for slow & error logs) in **OTLP/JSON** format every 30s. |
| **2. Streaming** | **Apache Kafka (KRaft)** | ZooKeeper-free event bus (`aiops-metrics`, `aiops-logs`) providing backpressure management. |
| **3. Storage (Lakehouse)** | **ClickHouse** | Column-oriented storage (`MergeTree`) centralizing time-series metrics and logs in a unified repository (`aiops`). |
| **4. Intelligence & RCA** | **Python, Pandas, Scikit-Learn** | Real-time preprocessing, **Isolation Forest** inference (`inference.py`), and delayed correlation (`correlation.py`). |
| **5. Visualization & Alerting** | **Grafana + MS Teams** | Region-based anomaly overlays, contextual log drill-downs, and automated Webhook notifications. |

---

## 🧠 Data Science & MLOps Methodology

### 1. Feature Engineering & Temporal Encoding
* **Domain-Driven Feature Selection:** 12 high-value predictive metrics (4 host system indicators + 8 MySQL metrics: *buffer pool free*, *row lock waits*, *tmp disk tables*, read/write operations, *threads connected/running*, etc.).
* **Counter Stationarization:** First-order temporal differencing (`.diff()`) applied to cumulative counters to isolate instantaneous workload per 30-second interval.
* **Cyclical Time Encoding:** Trigonometric projection (`hour_sin`, `hour_cos`) enabling the model to capture diurnal traffic cycles (peak vs. off-peak hours) without midnight discontinuity.

### 2. Unsupervised Modeling & Statistical Threshold Calibration
* **Algorithm:** `IsolationForest` (`n_estimators=100`, `max_samples=512`, `contamination=0.01`, `random_state=42`).
* **Healthy Baseline:** Trained on **5,786 vectors** (~48 hours of nominal diurnal traffic simulated via *Sysbench OLTP*).
* **Unbiased Critical Threshold:** Statistically calibrated from the minimum decision score observed on the healthy baseline ($S_c = -0.0753$) to eliminate background noise while preserving full sensitivity to true incidents.

### 3. Delayed Temporal Correlation (RCA)
To resolve the chronological paradox caused by asynchrony between continuous metrics and discrete logs, `correlation.py` implements:
* **10-Minute (600s) Grace Period & Incident Clustering:** Merges consecutive anomaly points into a single incident cluster to prevent alert flapping.
* **Sliding Investigation Window $[T - 5\text{ min}, T + 5\text{ min}]$** over `aiops.logs` to automatically classify each incident:
  * 🔴 **State `1` (Database-Related Root Cause):** Positive correlation with MySQL error logs or slow queries, generating a dynamic contextual *drill-down* link.
  * 🟠 **State `-1` (Infrastructure Cause / Silent Signal):** Confirmed metric deviation with no corresponding DBMS log trace, pointing to underlying host/infrastructure issues.
  * ⚪ **State `0` (Pending):** Newly detected anomaly awaiting completion of its observation window.

---

## 📊 Experimental Results

Evaluated on a test dataset of **2,659 observations** featuring two controlled fault-injection scenarios (*Sysbench* OLTP workloads at 64 and 128 concurrent threads):

| Metric | Raw Threshold (`0.0`) | Calibrated Threshold (`-0.0753`) | Impact |
| :--- | :---: | :---: | :---: |
| **True Positives (TP)** | 14 | **14** | 100% of injected incidents captured |
| **False Positives (FP)** | 61 | **1** | **-98.4% reduction in false alerts** |
| **Precision** | 18.67% | **93.33%** | **+74.66 pts** |
| **Recall** | 100.00% | **100.00%** | Zero missed incidents (`FN = 0`) |
| **$F_1$-Score** | 31.46% | **96.55%** | **+65.09 pts** |
| **ROC-AUC** | 0.999 | **0.999** | Near-perfect class separability |

* **MLOps Runtime Footprint:** Average inference latency of **15.32 ms** (**0.051%** of the 30s collection cycle) and serialized model size of **1.78 MB**.

<img width="376" height="139" alt="Screenshot 2026-12-06 234929" src="https://github.com/user-attachments/assets/3f62139a-bee1-4874-92c8-6862bd1a280b" />

---

## 🚀 Quickstart & Installation

### Prerequisites
* Docker / Podman & `docker-compose`
* Python 3.10+
* Target MySQL instance (with `slow_query_log` enabled)

### 1. Start the Infrastructure (Kafka, ClickHouse, Grafana)
```bash
docker-compose up -d
