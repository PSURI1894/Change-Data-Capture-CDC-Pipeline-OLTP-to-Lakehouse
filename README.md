# Change Data Capture (CDC) Pipeline: OLTP to Lakehouse

## 1. Overview
A highly optimized, production-grade **Change Data Capture (CDC)** data replication pipeline designed to capture real-time, transaction-level row changes from operational **PostgreSQL** and **MySQL** databases without degrading source performance, offloading them into a **Delta Lake**-powered Lakehouse on object storage (**MinIO/S3**).

This project guarantees exactly-once processing, maintains strict per-key ordering, captures schema evolution automatically, handles delete/tombstone records seamlessly, and exposes both **current-state (SCD-1)** and **historical audit-trail (SCD-2)** layers for down-stream analytics and business intelligence using **dbt Core**.

---

## 2. System Architecture

```
  +-------------------+        +-------------------+
  | PostgreSQL Source |        |   MySQL Source    |
  | (wal_level=logical|        |  (binlog: ROW)    |
  +---------+---------+        +---------+---------+
            |                            |
            +------------+---------------+
                         |
                         v
            +------------+------------+
            |  Debezium CDC Connect   |
            | (Kafka Connect cluster) | <---> Confluent Schema Registry
            +------------+------------+
                         |
                         v
            +------------+------------+
            |    Apache Kafka Topics  |
            |  (Partitioned by PK)    |
            +------------+------------+
                         |
                         v
            +------------+------------+
            | Spark Structured Stream |
            |      (Bronze Raw)       |
            +------------+------------+
                         |
                         v
            +------------+------------+
            |  MinIO Lakehouse S3     |
            | (Delta Lake Raw Appends)|
            +------------+------------+
                         |
            +------------+------------+
            | Spark Silver Merge Job  | <--- Triggered every 5 min
            +------------+------------+
                         |
            +------------+------------+
            |   Silver Current Table  | <--- Target Delta Table
            |   (Z-ORDER on Join PK)  |
            +-------------------------+
```

---

## 3. Technology Stack
- **CDC Layer**: Debezium 2.5 (connectors for Postgres logical replication and MySQL binlog)
- **Streaming Substrate**: Apache Kafka 3.6 + Kafka Connect distributed mode
- **Schema Management**: Confluent Schema Registry + Avro serialization
- **Lakehouse Engines**: Apache Spark 3.5 with Delta Lake 3.0
- **Storage Substrate**: MinIO / AWS S3 (Lakehouse Object Storage)
- **Orchestration**: Apache Airflow 2.8 for snapshots, data reconciliations, and compactations
- **Data Transformation**: dbt Core 1.7 for Gold-layer facts and dimensions modeling
- **Monitoring**: Prometheus & Grafana for CDC lag and stream performance metric dashboards
- **CI/CD**: Github Actions for automated python testing and schema lint checks

---

## 4. In-Depth Operational Patterns

### 4.1. Out-of-Order CDC Log Resolution
In transactional networks, data packets can arrive out of order. Standard ingestion updates can write stale records over clean states. To guarantee absolute consistency, the Silver Merge engine utilizes Spark window analytical functions inside micro-batches to isolate updates, ranking records by transaction timestamp (`source_ts_ms`) and database transaction sequence (`source_lsn`) as the definitive tiebreaker:
```python
window_spec = Window.partitionBy("customer_id").orderBy(col("source_ts_ms").desc(), col("source_lsn").desc())
deduped_updates = bronze_df.withColumn("row_num", row_number().over(window_spec)).filter(col("row_num") == 1)
```

### 4.2. Low-Impact Chunked Initial Snapshotting
During initial pipeline activation, loading large tables (e.g. 50M+ rows) using default full-table queries locks tables and triggers resource exhaustion. This project leverages an **Apache Airflow** pipeline to segment primary key limits into balanced ranges (chunks of 50,000 ids) and executes parallel Spark threads to extract data from a read-replica server directly into the Delta Bronze layer without locks.

### 4.3. Type-2 Slowly Changing Dimensions (SCD-2) History Tracking
A secondary ingestion flow captures transactional modifications to populate target historical tables. The `silver_history.py` engine manages active flags (`is_current = true/false`) and timelines (`valid_from` to `valid_to`), enabling full transaction time travel audits for historical reporting.

### 4.4. Automated Zero-Data-Loss Reconciliation
To assure data reliability, a daily data reconciler DAG queries random segments in the source database, computes SHA256 hashes across designated business columns, and verifies them against the matched target Delta tables, immediately firing PagerDuty/Slack alarms if drift is detected.

---

## 5. Getting Started

### 5.1. Spin Up the Local Infrastructure
Initialize the docker containers:
```bash
make up
```

### 5.2. Deploy Debezium CDC Connectors
```bash
curl -X POST -H "Content-Type: application/json" --data @debezium/pg-connector-customers.json http://localhost:8083/connectors
curl -X POST -H "Content-Type: application/json" --data @debezium/my-connector-inventory.json http://localhost:8083/connectors
```

### 5.3. Run Streaming Ingestions
Start the Spark Structured Streaming engine to stream Kafka events to Delta:
```bash
make run-streamer
```

### 5.4. Run tests
Run the pytest test suite:
```bash
make test
```
