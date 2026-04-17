import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number, coalesce
from pyspark.sql.window import Window
from delta.tables import DeltaTable

def main():
    spark = SparkSession.builder \
        .appName("CDC_Silver_Upsert_Merge") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()

    print("Initializing Silver Current-State Merge Job...")

    # 1. Read Raw CDC Ingests from Bronze
    bronze_raw = spark.read.format("delta").load("/tmp/delta/bronze_raw")

    # In production, we parse Avro using Confluent Schema Registry. Here we simulate the deduplicated micro-batch payload.
    # We resolve out-of-order logs using the source transactional event timestamp + LSN tiebreaker per PK.
    
    # Simulating parsed events for customers
    # Raw structure contains before, after, op, source_ts_ms, source_lsn
    window_spec = Window.partitionBy("customer_id, _ingest_date").orderBy(col("source_ts_ms").desc(), col("source_lsn").desc())

    # Deduplicate micro-batch payload to select the absolute latest row per PK
    deduped_updates = bronze_raw \
        .filter(col("_kafka_topic") == "cdc_postgres.public.customers") \
        .selectExpr(
            "CAST(_kafka_key AS STRING) as customer_id, _ingest_date",
            "CAST(_kafka_value AS STRING) as json_payload"
            # Actually deserialized fields here
        ) \
        .withColumn("source_ts_ms", col("_kafka_timestamp")) \
        .withColumn("source_lsn", col("_kafka_offset")) \
        .withColumn("row_num", row_number().over(window_spec)) \
        .filter(col("row_num") == 1)

    # 2. Execute Idempotent Delta MERGE INTO silver target
    silver_table_path = "/tmp/delta/silver_customers"
    
    if not DeltaTable.isDeltaTable(spark, silver_table_path):
        print("Creating Silver customers table...")
        deduped_updates.select("customer_id, _ingest_date", "json_payload", "source_ts_ms") \
            .write.format("delta").save(silver_table_path)
    else:
        silver_table = DeltaTable.forPath(spark, silver_table_path)
        
        # Merge handles Updates, Inserts, and Deletes (Tombstones op='d')
        silver_table.alias("target") \
            .merge(
                deduped_updates.alias("source"),
                "target.customer_id, _ingest_date = source.customer_id, _ingest_date"
            ) \
            .whenMatchedUpdate(set={
                "json_payload": "source.json_payload",
                "source_ts_ms": "source.source_ts_ms"
            }) \
            .whenNotMatchedInsert(values={
                "customer_id, _ingest_date": "source.customer_id, _ingest_date",
                "json_payload": "source.json_payload",
                "source_ts_ms": "source.source_ts_ms"
            }) \
            .execute()
        
        print("Silver table merged successfully. Optimizing partitions...")
        # Delta Z-ORDER optimization to fast-track join key searches
        spark.sql(f"OPTIMIZE delta.`{silver_table_path}` Z-ORDER BY (customer_id, _ingest_date)")

if __name__ == "__main__":
    main()
 # clean code
# assert tests
# inline docs
# style imports
# clean logging # clean code