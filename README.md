# 🔴 Financial Fraud Detection System

Real-time fraud detection pipeline built on **6.3M+ transactions** using Apache Kafka streaming and PySpark Structured Streaming.

## Overview

This project detects fraudulent financial transactions in a streaming setup. Transactions are produced into a Kafka topic, consumed and scored by a PySpark Structured Streaming job, and the results feed a live dashboard. A separate batch training pipeline trains the detection model on historical data.

The dataset is extremely imbalanced — only **0.13%** of transactions are fraudulent — so the pipeline uses **SMOTE oversampling** and evaluates with metrics suited to imbalanced classification: **ROC-AUC, Precision–Recall and F1**, instead of plain accuracy.

## Architecture

```
Transactions ──► Kafka Producer ──► Kafka Topic ──► PySpark Structured Streaming ──► Dashboard
                 (producer.py)                        (streaming_consumer.py)        (dashboard.html)

Historical data ──► Batch Training (batch_training.py) ──► Trained model
```

## Tech Stack

- **Python** · **PySpark 3.5.1** · **Apache Kafka** (kafka-python)
- **Pandas** · **Matplotlib** · **Plotly** · **PyArrow**
- **Docker Compose** for the full streaming environment

## Repository Structure

| Path | Description |
|---|---|
| `01_data_exploration.ipynb` | EDA on the transaction dataset (4+ visualizations) |
| `scripts/producer.py` | Streams transactions into Kafka |
| `scripts/streaming_consumer.py` | PySpark Structured Streaming consumer that scores transactions |
| `scripts/batch_training.py` | Batch model training with SMOTE for class imbalance |
| `scripts/update_dashboard.py` | Updates the monitoring dashboard |
| `dashboard.html` | Live fraud monitoring dashboard |
| `docker-compose-full.yml` | Full Kafka + Spark environment |
| `Dockerfile` / `start_container.py` | Container setup and startup |

## Getting Started

```bash
# Install dependencies
pip install -r requirements.txt

# Start the full streaming environment (Kafka + Spark)
docker compose -f docker-compose-full.yml up
```

Then run the producer and the streaming consumer from `scripts/` to see transactions being scored in real time on the dashboard.

## Key Highlights

- End-to-end streaming pipeline: Kafka ingestion → Spark scoring → live dashboard
- Handles extreme class imbalance (0.13% fraud) with SMOTE
- Evaluated with ROC-AUC, Precision–Recall and F1
- Fully containerized with Docker Compose

---

Built by [Muhammad Adil Khan](https://github.com/adil-7t1) · BS Data Science, University of Central Punjab
