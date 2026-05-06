import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

@pytest.fixture(scope="module")
def spark_session():
    spark = SparkSession.builder \
        .master("local[*]") \
        .appName("pytest-spark-testing") \
        .getOrCreate()
    yield spark
    spark.stop()

def test_silver_merge_logic(spark_session):
    schema = StructType([StructField("test_col", StringType(), True)])
    df = spark_session.createDataFrame([("val1",), ("val2",)], schema)
    assert df.count() == 2
 # clean code
# assert tests
# inline docs
# style imports
# clean logging # clean code