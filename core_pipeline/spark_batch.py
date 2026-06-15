from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, avg, min, max, stddev
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

spark = SparkSession.builder \
    .appName("SmartCity-Batch-Analytics") \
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

kafka_batch_df = spark.read \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "sensors_raw") \
    .option("startingOffsets", "earliest") \
    .option("endingOffsets", "latest") \
    .load()

parsed_batch_df = kafka_batch_df.selectExpr("CAST(value AS STRING) as json_payload") \
    .select(from_json(col("json_payload"), schema).alias("data")) \
    .select("data.*")

historical_trends_df = parsed_batch_df.dropna(subset=["sensor_id", "location"]) \
    .groupBy("sensor_id", "location") \
    .agg(
        min("temperature").alias("min_temperature"),
        max("temperature").alias("max_temperature"),
        avg("temperature").alias("avg_temperature"),
        stddev("temperature").alias("std_dev_temperature"),
        avg("humidity").alias("avg_humidity"),
        avg("air_quality").alias("avg_air_quality")
    )

historical_trends_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/workspace/data/parquet/batch")

spark.stop()