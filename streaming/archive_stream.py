from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)


# ============================================================
# 1. Configuration
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "olist.orders"

HDFS_OUTPUT_PATH = "hdfs://namenode:8020/commercepulse/archive"

CHECKPOINT_PATH = (
    "hdfs://namenode:8020/commercepulse/checkpoints/archive"
)


# ============================================================
# 2. Schema of Kafka events
# ============================================================

EVENT_SCHEMA = StructType([
    StructField("event_type", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("order_id", StringType(), True),

    # Fields specific to order_placed
    StructField("seller_id", StringType(), True),
    StructField("customer_state", StringType(), True),
    StructField("seller_state", StringType(), True),
    StructField("product_category", StringType(), True),

    StructField("n_items", DoubleType(), True),
    StructField("n_sellers", DoubleType(), True),
    StructField("price_total", DoubleType(), True),
    StructField("freight_total", DoubleType(), True),
    StructField("weight_total_g", DoubleType(), True),
    StructField("volume_total_cm3", DoubleType(), True),

    StructField("payment_type", StringType(), True),
    StructField("installments", DoubleType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("purchase_hour", DoubleType(), True),
    StructField("purchase_dow", DoubleType(), True),
    StructField("promised_days", DoubleType(), True),

    StructField("estimated_delivery_ts", StringType(), True),

    # Field specific to order_delivered
    StructField("is_late", DoubleType(), True),
])


# ============================================================
# 3. Create Spark session
# ============================================================

spark = (
    SparkSession.builder
    .appName("CommercePulse-Kafka-Archive")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Starting CommercePulse Kafka archive job...")


# ============================================================
# 4. Read events from Kafka
# ============================================================

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)


# ============================================================
# 5. Convert Kafka JSON messages into structured columns
# ============================================================

json_stream = kafka_stream.select(
    col("value").cast("string").alias("json")
)

parsed_stream = json_stream.select(
    from_json(col("json"), EVENT_SCHEMA).alias("event")
)

events = (
    parsed_stream
    .select("event.*")
    .filter(col("event_type").isNotNull())
)


# ============================================================
# 6. Write events as Parquet files in HDFS
# ============================================================

query = (
    events.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", HDFS_OUTPUT_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="30 seconds")
    .start()
)


# ============================================================
# 7. Keep the streaming application running
# ============================================================

print(f"Kafka topic: {KAFKA_TOPIC}")
print(f"HDFS archive: {HDFS_OUTPUT_PATH}")
print(f"Checkpoint: {CHECKPOINT_PATH}")
print("Streaming is running. Press Ctrl+C to stop.")

query.awaitTermination()