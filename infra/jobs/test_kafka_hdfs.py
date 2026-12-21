"""Infrastructure smoke test with raw Kafka records, separate from B's Olist archive."""
import argparse

from pyspark.sql import SparkSession

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--topic", required=True)
parser.add_argument("--path", required=True, help="Dedicated HDFS test directory")
parser.add_argument("--expected", type=int, required=True)
args = parser.parse_args()
if not args.path.startswith("hdfs://namenode:8020/commercepulse/tests/"):
    parser.error("Use a dedicated path under /commercepulse/tests/")

spark = SparkSession.builder.appName("CommercePulse-Kafka-HDFS-Test").getOrCreate()
try:
    assert spark.sparkContext.master == "spark://spark-master:7077"
    records = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("topic", "partition", "offset", "CAST(value AS STRING) AS value")
    )
    query = (
        records.writeStream.format("parquet")
        .option("path", args.path + "/archive")
        .option("checkpointLocation", args.path + "/checkpoint")
        .trigger(availableNow=True).start()
    )
    query.awaitTermination()
    archive = spark.read.parquet(args.path + "/archive")
    count = archive.count()
    unique = archive.select("topic", "partition", "offset").distinct().count()
    assert count == unique == args.expected, (count, unique, args.expected)
    archive.show(truncate=False)
    # Exercise Spark access to all three application directories without altering their contents.
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
    for directory in ("archive", "checkpoints/orders_archive", "gold/indicators"):
        probe = spark._jvm.org.apache.hadoop.fs.Path(
            "/commercepulse/" + directory + "/.probe-" + spark.sparkContext.applicationId
        )
        stream = fs.create(probe, False)
        stream.write(65)
        stream.close()
        source = fs.open(probe)
        assert source.read() == 65
        source.close()
        assert fs.delete(probe, False)
    print(f"KAFKA + HDFS TEST PASSED: {count} records, master={spark.sparkContext.master}")
finally:
    spark.stop()
