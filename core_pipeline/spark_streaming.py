from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, when
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

spark = SparkSession.builder \
    .appName("SmartCity-Streaming-Pipeline") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("location", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("air_quality", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "sensors_raw") \
    .option("startingOffsets", "earliest") \
    .load()

parsed_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
    .select(from_json(col("json_payload"), schema).alias("data")) \
    .select("data.*")

cleaned_df = parsed_df.dropna(subset=["sensor_id", "location"])

cleaned_df = cleaned_df.withColumn(
    "humidity", 
    when((col("humidity") < 0) | (col("humidity").isNull()), 0.0).otherwise(col("humidity"))
).withColumn(
    "air_quality",
    when((col("air_quality") < 0) | (col("air_quality").isNull()), 0).otherwise(col("air_quality"))
)

cleaned_df = cleaned_df.withColumn("event_time", col("timestamp").cast("timestamp"))

analytics_df = cleaned_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(window(col("event_time"), "5 minutes"), col("location"), col("sensor_id")) \
    .agg(
        avg("temperature").alias("avg_temperature"),
        avg("air_quality").alias("avg_air_quality")
    )

final_alerts_df = analytics_df.filter(col("avg_temperature") > 35) \
    .withColumn("status_zone", when(col("avg_temperature") > 35, "CRITICAL_TEMPERATURE_ALERT"))

query = final_alerts_df.writeStream \
    .format("json") \
    .outputMode("append") \
    .option("path", "/workspace/data/alerts") \
    .option("checkpointLocation", "/workspace/data/checkpoint") \
    .start()
    
console_query = final_alerts_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()