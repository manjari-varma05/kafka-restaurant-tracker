from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count
from pyspark.sql.types import StructType, StringType, FloatType, IntegerType
from pyspark.sql.functions import window
# Create Spark session
spark = SparkSession.builder \
    .appName("KafkaSparkHDFS") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Define schema
schema = StructType() \
    .add("restaurant", StringType()) \
    .add("rating", FloatType()) \
    .add("cost", IntegerType()) \
    .add("location", StringType())

# Read streaming data from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "host.docker.internal:9092") \
    .option("subscribe", "restaurant_orders") \
    .load()

# Convert JSON string to columns
json_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

#  PROCESSING (aggregation)
result = json_df \
    .withColumn("timestamp", current_timestamp()) \
    .groupBy(
        window("timestamp", "1 minute"),
        "restaurant"
    ).count()
#  WRITE TO HDFS
query = result.writeStream \
    .outputMode("complete") \
    .format("csv") \
    .option("path", "hdfs://namenode:9000/user/restaurant_output/") \
    .option("checkpointLocation", "hdfs://namenode:9000/user/checkpoints/") \
    .start()

query.awaitTermination()