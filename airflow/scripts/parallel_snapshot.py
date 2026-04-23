# Script run by Spark to fetch parallel chunks via JDBC from transactional tables
import sys
from pyspark.sql import SparkSession

def main():
    spark = SparkSession.builder \
        .appName("Parallel_JDBC_Snapshot") \
        .getOrCreate()

    # Define boundary limits and parallel chunk partitions
    connection_url = "jdbc:postgresql://postgres-source:5432/ecom_db"
    
    # We partition heavy tables by PK range to utilize multiple executors simultaneously
    df = spark.read.format("jdbc") \
        .option("url", connection_url) \
        .option("dbtable", "orders") \
        .option("user", "app_user") \
        .option("password", "secret_password") \
        .option("partitionColumn", "order_date") \
        .option("lowerBound", "2026-01-01 00:00:00") \
        .option("upperBound", "2026-05-24 12:00:00") \
        .option("numPartitions", "8") \
        .load()

    # Save directly to Delta raw
    df.write.format("delta").mode("append").save("/tmp/delta/bronze_raw")
    print("Chunked Parallel Snapshot complete.")

if __name__ == "__main__":
    main()
 # clean code
# assert tests
# inline docs
# style imports
# clean logging # clean code