
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel

print("STEP 1 - Starting Spark", flush=True)

spark = SparkSession.builder \
    .master("local[1]") \
    .appName("HDFS-Model-Test") \
    .getOrCreate()

print("STEP 2 - Spark started", flush=True)

path = "hdfs://namenode:8020/commercepulse/models/late_delivery/v1/model"

jvm = spark._jvm
Path = jvm.org.apache.hadoop.fs.Path
fs = Path(path).getFileSystem(spark._jsc.hadoopConfiguration())

print("STEP 3 - Checking model path", flush=True)
print("EXISTS:", fs.exists(Path(path)), flush=True)

print("STEP 4 - Listing model files", flush=True)
for status in fs.listStatus(Path(path)):
    print(status.getPath().toString(), status.getLen(), flush=True)

print("STEP 5 - Loading model", flush=True)
model = PipelineModel.load(path)

print("SUCCESS - Model loaded:", len(model.stages), "stages", flush=True)

spark.stop()
