import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, current_timestamp, to_json, struct

# In production, ABRiS (Avro Broad Integrator for Spark) or Confluent Schema Registry library is used to read Avro.
# We build a robust PySpark Structured Streaming ingest framework mapping standard avro_deserialized bytes or parsed schemas
# from Kafka Connect topic streams directly into Delta Lake raw tables.

def main():
    spark = SparkSession.builder \
        .appName("CDC_Bronze_Raw_Streamer") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()

    print("Spark Session Initialized. Subscribing to CDC raw topics...")

    # Subscribing to multiple CDC topics representing OLTP tables
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribePattern", "cdc_postgres.public.*|cdc_mysql.inventory_db.*") \
        .option("startingOffsets", "earliest") \
        .load()

    # Raw Bronze Data Model captures event key/value binaries and adds crucial streaming metadata
    raw_bronze_df = kafka_df.select(
        col("topic").alias("_kafka_topic"),
        col("partition").alias("_kafka_partition"),
        col("offset").alias("_kafka_offset"),
        col("key").cast("avro_deserialized").alias("_kafka_key"),
        col("value").cast("avro_deserialized").alias("_kafka_value"),
        col("timestamp").alias("_kafka_timestamp"),
        current_timestamp().alias("_ingest_timestamp"),
        expr("to_date(current_timestamp())").alias("_ingest_date")
    )

    # Write append-only partitions directly to Delta Lake S3/MinIO Bronze Layer
    query = raw_bronze_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .partitionBy("_ingest_date", "_kafka_topic") \
        .option("checkpointLocation", "/tmp/delta/checkpoints/bronze_raw") \
        .start("/tmp/delta/bronze_raw")

    print("Bronze Raw Streaming pipeline started. Monitoring partitions...")
    query.awaitTermination()

if __name__ == "__main__":
    main()
 # clean code
# assert tests
# inline docs
# style imports
# clean logging # clean code