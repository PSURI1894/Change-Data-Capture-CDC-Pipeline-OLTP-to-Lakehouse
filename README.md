# Change Data Capture (CDC) Pipeline: OLTP to Lakehouse

A highly resilient, production-grade **Change Data Capture (CDC)** data replication pipeline designed to capture real-time, transaction-level row changes from operational **PostgreSQL** and **MySQL** databases without degrading source performance, offloading them into a **Delta Lake**-powered Lakehouse on object storage (**MinIO/S3**).

This project guarantees exactly-once processing, maintains strict per-key ordering, captures schema evolution automatically, handles delete/tombstone records seamlessly, and exposes both **current-state (SCD-1)** and **historical audit-trail (SCD-2)** layers for down-stream analytics and business intelligence using **dbt Core**.

---

## 1. System Architecture & Topology

The end-to-end data platform utilizes a decoupled, event-driven streaming substrate combined with a micro-batch merge layer to replicate transaction logs into Delta Lake:

```mermaid
flowchart TD
    subgraph Operational_Layer [OLTP Source Databases]
        PG[(PostgreSQL Core DB\nwal_level=logical\nmax_replication_slots=8)]
        MY[(MySQL Inventory DB\nbinlog_format=ROW\nbinlog_row_image=FULL)]
    end

    subgraph Ingestion_Substrate [Event Ingestion & Schema Governance]
        KC[Kafka Connect Cluster\nDistributed Mode\nDebezium 2.5 Connectors]
        SR[Confluent Schema Registry\nAvro Format\nBackward Compatibility]
        KB[[Kafka Topics\nPartitioned by Primary Key]]
    end

    subgraph Processing_Layer [Spark Structured Ingestion Engines]
        BS[Bronze Streamer\nSpark Structured Streaming\nAppend-Only Ingest]
        SM[Silver Merge\nDelta Lake MERGE INTO\nMicro-Batch Dedup]
        SH[History Streamer\nDelta Lake SCD-2 Engine\nTime Travel Invalidation]
        SE[Schema Watcher\nSide-car Auto-ALTER Daemon]
    end

    subgraph Lakehouse_Storage [Delta Lakehouse Storage Layer]
        BR[[Bronze Zone\nAppend-Only Raw Delta\nPartition: _ingest_date]]
        SL[[Silver Zone\nCurrent-State / SCD-1\nZ-ORDER on PK]]
        HI[[History Zone\nHistorical Trace / SCD-2\nis_current, valid_from/to]]
    end

    subgraph Orchestration_Analytics [Workflow Orchestration & Governance]
        AF[Apache Airflow 2.8\nSnapshot, Compaction & Audits]
        DBT[dbt Core 1.7\nDimensional Modeling]
        GO[(Gold Zone\nReporting Dimensions & Facts)]
    end

    PG -->|Logical Replication Slot| KC
    MY -->|Binary Logs| KC
    KC <-->|Avro Schemas Registration| SR
    KC -->|Kafka Partition Key hashing| KB
    KB -->|Spark Read Stream| BS
    BS -->|Appends raw events| BR
    BR -->|Periodic micro-batch trigger| SM
    BR -->|Active state analyzer| SH
    SM -->|Upserts/Deletes| SL
    SH -->|SCD-2 merge invalidations| HI
    SE <-->|Polls versions| SR
    SE -.->|Safe DDL Alteration| SL
    AF -->|Triggers chunked snapshot| BR
    AF -->|Triggers Delta compact/vacuum| BR
    AF -->|Computes SHA256 audits| SL
    SL -->|dbt model compilation| DBT
    DBT -->|Materializes analytics| GO
```

---

## 2. Comprehensive Technology Stack

- **CDC Engine**: Debezium 2.5 (Postgres logical replication decoder `pgoutput` and MySQL binary log reader)
- **Streaming Substrate**: Apache Kafka 3.6 + Kafka Connect distributed cluster (3 coordinate workers)
- **Schema Management**: Confluent Schema Registry + Apache Avro serialization format
- **Lakehouse Ingestion**: Apache Spark 3.5 with Delta Lake 3.0 (utilizing transactional logs and ACID writes)
- **Lakehouse Storage**: MinIO (acting as S3-compatible cloud object storage)
- **Workflow Orchestration**: Apache Airflow 2.8 for parallel snapshotting, data quality audits, and Delta maintenance
- **Analytics Engineering**: dbt Core 1.7 (using the dbt-spark adapter for semantic modeling)
- **Monitoring & Observability**: Prometheus JMX Exporter & Grafana for CDC replication lag dashboards
- **Local Dev Controller**: Makefile CLI & Docker Compose

---

## 3. Database Data Models & Schemas

### 3.1. Source Operational Databases (OLTP)
- **PostgreSQL (`customers` & `orders`)**: Handles user profiles and core purchases transactions.
- **MySQL (`product_inventory`)**: Supplemental operational tracking of product catalog and warehouse metrics.

### 3.2. Bronze Raw Lakehouse Layer
Appends every CDC change record chronologically, keeping complete historical operations metadata.
- **Schema**:
  - `_kafka_topic` (STRING): Originating Kafka topic.
  - `_kafka_partition` (INT): Kafka partition index.
  - `_kafka_offset` (LONG): Kafka message offset index.
  - `_kafka_key` (BINARY): Primary key schema serialized in Avro.
  - `_kafka_value` (BINARY): Full Debezium envelope (before, after, op, source_ts_ms, source_lsn).
  - `_kafka_timestamp` (TIMESTAMP): Kafka publish time.
  - `_ingest_timestamp` (TIMESTAMP): Ingestion timestamp.
  - `_ingest_date` (DATE - **Partition Key**): Date segment to control directories fan-out.

### 3.3. Silver Clean Current-State Layer (SCD-1)
Idempotent targets representing the current database state, optimized for direct analytics reads.
- **Schema** (e.g., `silver_customers`):
  - `customer_id` (STRING - **Join Primary Key**): Unique customer identifier.
  - `json_payload` (STRING): Cleansed and parsed customer attributes.
  - `source_ts_ms` (LONG): Transaction commit time.
  - `_last_updated_ts` (TIMESTAMP): System audit merge timestamp.
  - `_last_op` (STRING): Operation character (`c` = insert, `u` = update, `d` = delete).
  - `_source_lsn` (STRING): Source Log Sequence Number to resolve sequence order.

### 3.4. Silver Historical SCD-2 Layer
Preserves the history of all records, tracking updates by invalidating previous rows.
- **Schema**:
  - Contains all Silver fields + `_valid_from` (TIMESTAMP), `_valid_to` (TIMESTAMP), and `_is_current` (BOOLEAN).

---

## 4. Advanced CDC Engine Implementations

### 4.1. Out-of-Order CDC Log Resolution
Under network latency or broker restarts, event packets can land out of order. If an old transaction arrives after a newer transaction has been merged, it could overwrite the correct state. To prevent this, the Silver Merge engine (`silver_merge.py`) applies a window partition over primary keys, ranking rows by database commit timestamp (`source_ts_ms`) and Log Sequence Number (`source_lsn`) to identify and apply only the latest state:

**Rank Formula:**
```sql
row_number() over (
    PARTITION BY customer_id 
    ORDER BY source_ts_ms DESC, source_lsn DESC
)
```

```python
window_spec = Window.partitionBy("customer_id").orderBy(col("source_ts_ms").desc(), col("source_lsn").desc())
deduped_updates = bronze_df.withColumn("row_num", row_number().over(window_spec)).filter(col("row_num") == 1)
```

### 4.2. Low-Impact Chunked Parallel Initial Snapshotting
Loading heavy transactional tables (50M+ rows) using default full-table scans can lock source databases, triggering out-of-memory errors. 
This project features an **Apache Airflow** initial snapshot DAG (`initial_snapshot_dag.py`) that queries table primary key boundaries, segments them into balanced range chunks, and launches parallel Spark executor threads to read from a read-replica database directly into the Delta Bronze layer without locks:

**Parallel Range Chunk Formula:**
```text
Id Range Chunks = (max_id - min_id) / number_of_partitions
```

```python
df = spark.read.format("jdbc") \
    .option("url", "jdbc:postgresql://postgres-source:5432/ecom_db") \
    .option("partitionColumn", "order_date") \
    .option("lowerBound", "2026-01-01 00:00:00") \
    .option("upperBound", "2026-05-24 12:00:00") \
    .option("numPartitions", "8") \
    .load()
```

### 4.3. Type-2 Slowly Changing Dimensions (SCD-2) History Tracking
A specialized PySpark engine (`silver_history.py`) monitors incoming Bronze raw logs, matches them against target SCD-2 history tables, and runs a Delta MERGE operation:
- **Updates**: Updates existing active rows (`_is_current = true`) by setting `_is_current = false` and `_valid_to = current_timestamp`.
- **Inserts**: Inserts the new row with `_is_current = true`, `_valid_from = current_timestamp`, and `_valid_to = NULL`.

### 4.4. Rule-Based Cryptographic PII Masking
In compliance with GDPR and HIPAA data regulations, the Bronze-to-Silver transition integrates a rule-based masking library (`pii_masker.py`). Any columns tagged as sensitive (e.g., `email`, `phone`) are automatically masked using SHA-256 hashing before being written to downstream tables:

```python
def mask_pii_columns(df, columns_to_mask):
    masked_df = df
    for column in columns_to_mask:
        if column in df.columns:
            masked_df = masked_df.withColumn(column, sha2(col(column).cast("string"), 256))
    return masked_df
```

### 4.5. Automated Schema Evolution Side-Car Daemon
Operational schemas frequently change. The repository includes an automated side-car utility (`schema_evolution_watcher.py`) that watches Confluent Schema Registry for new Avro versions. If a compatible column is added, it automatically executes a safe `ALTER TABLE` DDL statement on the target Delta Lake tables, preventing downstream pipeline breakages:

```python
# Delta Lake safe schema evolution property
spark.config("spark.databricks.delta.schema.autoMerge.enabled", "true")
```

---

## 5. System Verification & Zero-Drift Reconciliation

To ensure 100% data integrity, a daily Airflow reconciliation job (`nightly_reconciliation_dag.py`) executes a zero-drift validation pipeline (`data_reconciler.py`):
1. Samples random primary key ranges from both the source database and the Silver Delta target.
2. Concatenates key business attributes and calculates a SHA-256 checksum aggregate:

**Checksum Verification Formula:**
```sql
SHA256(CONCAT(customer_id, email, phone))
```

3. Compares row counts and checksum hashes. If any mismatch or drift $> 0.001\%$ is detected, an alert is triggered (simulating PagerDuty/Slack notification integrations).

---

## 6. Performance & Scale Optimizations

- **Delta Lake Z-Ordering**: Silver tables undergo periodic Z-ORDER optimization on the primary keys. Z-Ordering groups data based on the primary key, reducing file-skipping scan times by up to $100\times$ during MERGE operations.
- **Spark Adaptive Query Execution (AQE)**: Spark shuffle partitions are managed dynamically using AQE to reduce partition fragmentation during micro-batches.
- **Kafka Connect JMX tuning**: Memory limit thresholds and Connect cluster JMX metrics are optimized for high throughput:
  ```yaml
  KAFKA_HEAP_OPTS: "-Xms2g -Xmx4g"
  CONNECT_JVM_ARGS: "-Dsun.net.inetaddr.ttl=60"
  ```

---

## 7. Getting Started

### 7.1. Clone & Spin Up the Infrastructure
Start the Docker Compose containers (Postgres, MySQL, Kafka, Zookeeper, Schema Registry, Spark Master/Worker, and MinIO):
```bash
make up
```

### 7.2. Deploy Debezium Connectors
Submit Postgres and MySQL replication slots to the Kafka Connect REST API:
```bash
curl -X POST -H "Content-Type: application/json" --data @debezium/pg-connector-customers.json http://localhost:8083/connectors
curl -X POST -H "Content-Type: application/json" --data @debezium/my-connector-inventory.json http://localhost:8083/connectors
```

### 7.3. Run Streaming Ingestions
Submit the Spark Structured Streaming raw Bronze consumer:
```bash
make run-streamer
```

### 7.4. Execute Tests & dbt Models
Verify code correctness and compile dbt semantic models:
```bash
make test
make dbt-compile
```

---

## 8. Operational Playbooks & Troubleshooting

- **WAL/Binlog Slot Depletion**: If a Spark stream is offline for too long and the WAL directory fills up, Postgres will disable the logical replication slot to protect the OS disk. The runbook (`docs/TROUBLESHOOTING.md`) outlines how to pause CDC, increase `max_wal_size`, trigger an Airflow snapshot backfill, and safely resume the streaming checkpoints.
- **Rebalance Storms**: Frequent group rebalances in Kafka Connect can freeze pipelines. Mitigate this by modifying connection timeouts inside the compose properties (`session.timeout.ms = 45000`).
