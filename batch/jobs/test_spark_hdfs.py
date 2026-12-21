
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, length

spark = (
    SparkSession.builder
    .appName("CommercePulse-HDFS-Integration-Test")
    .getOrCreate()
)

input_path = "hdfs://namenode:8020/commercepulse/tests/test.txt"
output_path = "hdfs://namenode:8020/commercepulse/gold/spark_test"

try:
    print("=== STEP 1: Reading from HDFS ===")

    df = spark.read.text(input_path)

    df.show(truncate=False)

    print("=== STEP 2: Distributed processing ===")

    processed = (
        df.repartition(2)
        .withColumn("text_length", length(col("value")))
    )

    processed.show(truncate=False)

    print("=== STEP 3: Writing Parquet to HDFS ===")

    processed.write.mode("overwrite").parquet(output_path)

    print("=== STEP 4: Reading Parquet back ===")

    result = spark.read.parquet(output_path)
    result.show(truncate=False)

    assert result.count() == 1

    print("SUCCESS: Spark + HDFS integration verified!")

finally:
    spark.stop()
