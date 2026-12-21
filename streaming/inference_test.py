
import logging
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)
from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array


# ============================================================
# 1. CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "olist.inference-test"

MODEL_PATH = (
    "hdfs://namenode:8020/commercepulse/models/late_delivery/v1/model"
)

HDFS_OUTPUT_PATH = (
    "hdfs://namenode:8020/commercepulse/predictions/late_delivery/test_v2"
)

CHECKPOINT_PATH = (
    "hdfs://namenode:8020/commercepulse/checkpoints/inference_test_v2"
)

THRESHOLD = 0.60
MODEL_VERSION = "v1"


# ============================================================
# 2. LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger("CommercePulseInference")


# ============================================================
# 3. SCHEMA KAFKA
# ============================================================

EVENT_SCHEMA = StructType([
    StructField("event_type", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("order_id", StringType(), True),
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
    StructField("is_late", DoubleType(), True),
])


# ============================================================
# 4. COLONNES ATTENDUES PAR LE MODELE
# ============================================================

INPUT_COLUMNS = [
    "order_id",
    "seller_id",
    "customer_state",
    "seller_state",
    "product_category",
    "payment_type",
    "n_items",
    "n_sellers",
    "price_total",
    "freight_total",
    "weight_total_g",
    "volume_total_cm3",
    "installments",
    "distance_km",
    "purchase_hour",
    "purchase_dow",
    "promised_days",
]


# ============================================================
# 5. SESSION SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("CommercePulse-Kafka-ML-Inference")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

logger.info("Starting CommercePulse ML inference")
logger.info("Spark version: %s", spark.version)


# ============================================================
# 6. CHARGEMENT DU MODELE
# ============================================================

logger.info("Loading model from HDFS: %s", MODEL_PATH)

model = PipelineModel.load(MODEL_PATH)

logger.info("Model %s loaded successfully", MODEL_VERSION)
logger.info("Number of stages: %d", len(model.stages))
logger.info("Decision threshold: %s", THRESHOLD)


# ============================================================
# 7. LECTURE KAFKA
# ============================================================

logger.info("Connecting to Kafka: %s", KAFKA_BOOTSTRAP_SERVERS)
logger.info("Subscribing to topic: %s", KAFKA_TOPIC)

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .option("maxOffsetsPerTrigger", "100")
    .load()
)


# ============================================================
# 8. PARSING JSON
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
# 9. FILTRAGE DES EVENEMENTS
# ============================================================

placed_events = (
    events
    .filter(col("event_type") == "order_placed")
    .select(
        *INPUT_COLUMNS,
        "event_ts",
        "estimated_delivery_ts",
    )
)


# ============================================================
# 10. TRAITEMENT DES MICRO-BATCHES
# ============================================================

def process_batch(batch_df, batch_id):

    start_time = time.time()

    logger.info("========== BATCH %s START ==========", batch_id)

    if batch_df.isEmpty():
        logger.info("Batch %s is empty", batch_id)
        return

    batch_df.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        row_count = batch_df.count()

        logger.info(
            "Batch %s contains %s order_placed events",
            batch_id,
            row_count,
        )

        logger.info("Batch %s: applying ML model", batch_id)

        predictions = model.transform(batch_df)

        results = (
            predictions
            .withColumn(
                "late_probability",
                vector_to_array(col("probability")).getItem(1)
            )
            .withColumn(
                "predicted_late",
                (
                    col("late_probability") >= lit(THRESHOLD)
                ).cast("int")
            )
            .withColumn(
                "model_version",
                lit(MODEL_VERSION)
            )
            .withColumn(
                "batch_id",
                lit(batch_id)
            )
            .select(
                "order_id",
                "seller_id",
                "event_ts",
                "estimated_delivery_ts",
                "late_probability",
                "predicted_late",
                "model_version",
                "batch_id",
            )
        )

        logger.info("Batch %s: writing predictions to HDFS", batch_id)

        results.write \
            .mode("append") \
            .parquet(HDFS_OUTPUT_PATH)

        duration = time.time() - start_time

        logger.info(
            "Batch %s completed successfully in %.2f seconds",
            batch_id,
            duration,
        )

    except Exception:
        logger.exception("Batch %s failed", batch_id)
        raise

    finally:
        batch_df.unpersist()

        logger.info("========== BATCH %s END ==========", batch_id)


# ============================================================
# 11. DEMARRAGE DU STREAMING
# ============================================================

logger.info("Starting Structured Streaming query")

query = (
    placed_events.writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="30 seconds")
    .start()
)


# ============================================================
# 12. INFORMATIONS ET ATTENTE
# ============================================================

logger.info("Kafka topic: %s", KAFKA_TOPIC)
logger.info("Model: %s", MODEL_VERSION)
logger.info("Threshold: %s", THRESHOLD)
logger.info("HDFS output: %s", HDFS_OUTPUT_PATH)
logger.info("Checkpoint: %s", CHECKPOINT_PATH)

logger.info("ML inference streaming is running")

try:
    query.awaitTermination()

except KeyboardInterrupt:
    logger.warning("Stop requested by user")

    query.stop()

    logger.info("Streaming query stopped")

finally:
    spark.stop()
    logger.info("Spark session stopped")
