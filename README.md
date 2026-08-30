# 🚖 NYC Taxi Data Engineering System & Real-Time Cloud Scaling Architecture

## 📌 Project Overview
This repository contains the end-to-end Data Engineering solution for processing **NYC Yellow Taxi trip records**. The system is divided into two comprehensive architectures:
1. **Assignment 1: Batch Data Pipeline (ETL, PostgreSQL Data Warehouse & Airflow)**
2. **Assignment 2: Real-Time Streaming System (Kafka KRaft Cluster, Python Producer/Consumer, Prometheus/Grafana Observability)**

---

# ☁️ Task 5: Production Cloud System Architecture (Scaling to 50,000 Events/Sec)

## 🎯 Scale Metrics Target (50,000 events/sec)
* **Throughput**: 50,000 events/sec ➡️ **3 Million events/min** ➡️ **4.32 Billion events/day**
* **Bandwidth**: ~25 MB/sec (~2.16 TB raw JSON payload per day)
* **Latency SLO**: End-to-end processing latency **< 500 ms**

---

## 🏗️ End-to-End Cloud System Architecture Blueprint

```text
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 1. INGESTION LAYER (50,000 events/sec)                                                 │
 │    50,000 Taxi Telemetry Devices / Mobile Apps ──> AWS Network Load Balancer (NLB)     │
 └───────────────────────────────────────────┬────────────────────────────────────────────┘
                                             │
                                             v
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 2. STREAM BROKER LAYER (AWS MSK / Confluent Cloud)                                    │
 │    Cluster: 6 Brokers (m5.4xlarge) across 3 Availability Zones (us-east-1a/b/c)        │
 │    Topic: 'taxi-trips-stream' | 32 Partitions | Replication Factor = 3                 │
 └───────────────────────────────────────────┬────────────────────────────────────────────┘
                                             │
                                             v
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 3. DISTRIBUTED STREAM PROCESSING ENGINE (Apache Flink on Amazon EKS)                   │
 │    Auto-scaling Kubernetes Pods (HPA) | RocksDB State Backend                            │
 │    - Computes 5-Minute Tumbling/Sliding Window Aggregations                           │
 │    - Watermarking handles out-of-order events (Allowed Lateness = 15 mins)             │
 └──────────────────────┬──────────────────────────────────┬──────────────────────────────┘
                        │                                  │
                        v                                  v
 ┌─────────────────────────────────────────┐    ┌─────────────────────────────────────────┐
 │ 4A. OLAP REAL-TIME STORAGE              │    │ 4B. COLD STORAGE / DATA LAKE            │
 │     ClickHouse Cloud / Snowflake        │    │     AWS S3 / GCS (Apache Iceberg)     │
 │     - Sub-second analytical queries     │    │     - Historical analytics & ML       │
 └──────────────────────┬──────────────────┘    └─────────────────────────────────────────┘
                        │
                        v
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │ 5. OBSERVABILITY & ALERTING LAYER                                                     │
 │    Prometheus + Managed Grafana + Datadog + PagerDuty (Alert on Consumer Lag > 10,000)   │
 └────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 🛠️ Layer Specifications

### 1. Ingestion Layer
* **AWS Network Load Balancer (NLB)** + **Amazon API Gateway** with mTLS auth and AWS WAF DDoS protection.

### 2. Message Broker Layer (AWS MSK / Confluent Cloud)
* **6 Brokers (`kafka.m5.4xlarge`)** spread across 3 Availability Zones (`us-east-1a`, `us-east-1b`, `us-east-1c`).
* Topic `taxi-trips-stream` provisioned with **32 Partitions** to allow 32 parallel worker nodes.

### 3. Stream Processing Engine (Apache Flink on Amazon EKS)
* **RocksDB State Backend** with incremental checkpointing to Amazon S3 every 10 seconds.
* Computes **5-minute sliding window aggregations** (`total_trips`, `total_revenue`, `avg_fare_per_mile`).
* **Watermarking**: Accommodates up to 15 minutes of late/out-of-order event arrivals.

### 4. Analytical Storage (ClickHouse + S3 Data Lake)
* **ClickHouse Cloud**: Columnar engine handling 100,000+ inserts/sec for sub-100ms dashboard queries.
* **Amazon S3 Data Lake**: Long-term Parquet / Apache Iceberg table storage for AI/ML training.

### 5. Observability & Alerting
* **Datadog / Prometheus + Grafana Cloud**: PagerDuty alerts auto-trigger if consumer lag exceeds 10,000 events.

---

## 💰 Estimated Monthly Cloud Infrastructure Cost (AWS)

| Component | AWS Resource | Specs | Estimated Cost ($/Month) |
| :--- | :--- | :--- | :--- |
| **Kafka Cluster** | AWS MSK | 6 x `m5.4xlarge` (Multi-AZ) | ~$1,800 / month |
| **Stream Processing** | Amazon EKS (Flink) | 10 x `c5.2xlarge` EC2 Nodes | ~$950 / month |
| **OLAP Database** | ClickHouse Cloud | 32 GB RAM / 8 vCPU Node | ~$450 / month |
| **Data Lake Storage** | Amazon S3 | ~2.5 TB / Month (Parquet/Iceberg) | ~$60 / month |
| **Monitoring & Logs** | Datadog / Grafana | Metrics + Log Ingestion | ~$240 / month |
| **TOTAL ESTIMATED COST** | - | - | **~$3,500 / Month** |
