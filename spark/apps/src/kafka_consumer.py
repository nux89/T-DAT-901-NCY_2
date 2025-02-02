from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, explode
from pyspark.sql.types import *
import os

def create_spark_session():
    return SparkSession.builder \
        .appName("KafkaParquetWriter") \
        .config("spark.driver.extraClassPath", "/opt/bitnami/spark/jars/*") \
        .config("spark.executor.extraClassPath", "/opt/bitnami/spark/jars/*") \
        .config("spark.sql.streaming.checkpointLocation", "/opt/bitnami/spark/data/checkpoints") \
        .config("spark.executor.memory", "1g") \
        .config("spark.driver.memory", "1g") \
        .getOrCreate()

def create_schema():
    return ArrayType(StructType([
        StructField("instType", StringType(), True),
        StructField("instId", StringType(), True),
        StructField("last", DoubleType(), True),
        StructField("lastSz", DoubleType(), True),
        StructField("askPx", DoubleType(), True),
        StructField("askSz", DoubleType(), True),
        StructField("bidPx", DoubleType(), True),
        StructField("bidSz", DoubleType(), True),
        StructField("open24h", DoubleType(), True),
        StructField("high24h", DoubleType(), True),
        StructField("low24h", DoubleType(), True),
        StructField("volCcy24h", DoubleType(), True),
        StructField("vol24h", DoubleType(), True),
        StructField("ts", StringType(), True),
        StructField("sodUtc0", DoubleType(), True),
        StructField("sodUtc8", DoubleType(), True)
    ]))

def process_stream():
    spark = create_spark_session()
    schema = create_schema()

    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "currencies") \
        .option("startingOffsets", "earliest") \
        .option("kafka.security.protocol", "PLAINTEXT") \
        .option("failOnDataLoss", "false") \
        .load()

    # Parse le JSON et explose le tableau
    parsed_df = df.select(
        explode(from_json(col("value").cast("string"), schema)).alias("data")
    ).select("data.*")

    # Conversion du timestamp
    parsed_df = parsed_df.withColumn("ts", col("ts").cast(TimestampType()))

    # Débogage
    parsed_df.printSchema()
    parsed_df.writeStream \
        .foreachBatch(lambda df, epochId: print(f"Batch {epochId}:", df.show(truncate=False))) \
        .start()

    query = parsed_df \
        .writeStream \
        .format("parquet") \
        .option("path", "/opt/bitnami/spark/data/currencies") \
        .option("checkpointLocation", "/opt/bitnami/spark/data/checkpoints") \
        .partitionBy("instId") \
        .trigger(processingTime="1 minute") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    process_stream()
