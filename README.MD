# Elite Health Platform

End-to-end data engineering platform for processing global health indicators using batch and streaming pipelines.

---

## Overview

This project simulates a production-grade data platform that ingests, processes, and analyzes WHO-like health data using modern data engineering tools.

---

## Architecture

* **Kafka** → Real-time ingestion
* **Flink** → Stream processing & aggregation
* **Spark** → Batch analytics
* **PostgreSQL** → Data warehouse
* **dbt** → Data modeling layer
* **Kestra** → Pipeline orchestration
* **Grafana** → Monitoring & dashboards

---

## Data Flow

1. Python producer generates health metrics
2. Kafka streams data (`health-data` topic)
3. Flink processes real-time transformations
4. Spark performs batch aggregations
5. Data stored in PostgreSQL warehouse
6. dbt builds analytical models
7. Grafana visualizes metrics

---

## How to Run

```bash
docker-compose up -d
```

### Start ingestion

```bash
python ingestion/producer.py
```

### Run streaming job

```bash
python streaming/flink_job.py
```

### Run batch processing

```bash
spark-submit spark/batch_job.py
```

### Run dbt models

```bash
cd dbt && dbt run
```

---

## Key Features

* Real-time + batch hybrid architecture
* Kafka-based event streaming
* Flink stream processing
* Spark analytics layer
* dbt transformations
* Data quality checks (Bruin)
* Containerized deployment

---

## Tech Stack

Kafka • Flink • Spark • PostgreSQL • dbt • Kestra • Docker • Python

---

## Purpose

Portfolio project demonstrating **senior-level data engineering skills** including distributed systems, streaming pipelines, and modern data stack design.
